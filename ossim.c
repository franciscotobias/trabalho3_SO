#define _GNU_SOURCE
#include <stdio.h>
#include <unistd.h>
#include <string.h>
#include <signal.h>
#include <stdlib.h>
#include <errno.h>
#include <pthread.h>
#include <dirent.h>
#include <time.h>

#include "scheduler.h"
#include "virtmem.h"
#include "msg.h"
#include "queue.h"

#define MAX_CORES 64

static volatile sig_atomic_t keep_running = 1;

/* So async-signal-safe: apenas muda a flag. A main() faz o resto do shutdown. */
void handle_signal(int sig) {
    (void)sig;
    keep_running = 0;
}

int parse_uint_arg(const char *name, const char *val, int min, int *out) {
    char *endptr;
    errno = 0;
    long v = strtol(val, &endptr, 10);
    if (errno != 0 || *endptr != '\0' || v < min) {
        fprintf(stderr, "Error: invalid number for %s: %s\n", name, val);
        return -1;
    }
    *out = (int)v;
    return 0;
}

int parse_args(int argc, char *argv[], int *vpages, int *pframes, int *threshold,
               int *cores, int *quantum, int *seed) {
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--vpages") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--vpages", argv[++i], 1, vpages) < 0) return -1;
        } else if (strcmp(argv[i], "--pframes") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--pframes", argv[++i], 1, pframes) < 0) return -1;
        } else if (strcmp(argv[i], "--threshold") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--threshold", argv[++i], 0, threshold) < 0) return -1;
        } else if (strcmp(argv[i], "--cores") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--cores", argv[++i], 1, cores) < 0) return -1;
            if (*cores > MAX_CORES) {
                fprintf(stderr, "Error: --cores max is %d\n", MAX_CORES);
                return -1;
            }
        } else if (strcmp(argv[i], "--quantum") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--quantum", argv[++i], 1, quantum) < 0) return -1;
        } else if (strcmp(argv[i], "--nolocklog") == 0) {
            simsync_set_lock_log(0);       // nao imprime as linhas "Lock de ..." (o campo LOCKS= mantem-se)
        } else if (strcmp(argv[i], "--seed") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--seed", argv[++i], 0, seed) < 0) return -1;
        } else if (strcmp(argv[i], "--vm") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "Error: --vm requires a name [FIFO, RANDOM, LRU, NRU, CLOCK]\n");
                return -1;
            }
            if (set_eviction_algo(argv[++i]) < 0) {
                fprintf(stderr, "Error: invalid / unimplemented eviction algo: %s\n", argv[i]);
                return -1;
            }
        } else if (strcmp(argv[i], "--sched") == 0) {
            if (i + 1 >= argc || set_sched_algo(argv[++i]) < 0) {
                fprintf(stderr, "Error: --sched requires FIFO, RR or MLFQ\n");
                return -1;
            }
        } else if (strcmp(argv[i], "--help") == 0) {
            printf("Usage: %s [--cores N] [--sched FIFO|RR|MLFQ] [--quantum MS] [--vpages N] "
                   "[--pframes N] [--threshold N] [--vm FIFO|RANDOM|LRU|NRU|CLOCK] [--seed N] [--nolocklog]\n", argv[0]);
            return 1;
        } else {
            fprintf(stderr, "Unknown option: %s\nTry --help\n", argv[i]);
            return -1;
        }
    }
    return 0;
}

/**
 * Serve the page list of the burst that was just placed on a CORE: um vm_access()
 * por pagina (hit ou falta + evicao). Um id negativo no .csv e uma escrita (dirty).
 *
 * NAO ha lock global: cada acesso adquire so o que precisa (ver virtmem.c / simsync.h):
 *   hit   -> pt_P<pid>
 *   falta -> frame_table -> pt da vitima -> swap, depois pt_P<pid>
 * Assim dois cores so se bloqueiam um ao outro quando mexem na MESMA estrutura.
 */
void handle_pages(int core_id, pcb_t *task, sim_t *sim) {
    sim_log("PAGES: %u acesso(s) a paginas servidos pelo core %d", task->requested_pages.count, core_id);
    for (uint32_t i = 0; i < task->requested_pages.count; i++) {
        int vpn = task->requested_pages.ids[i];
        int is_write = 0;
        if (vpn < 0) { is_write = 1; vpn = -vpn; }
        vm_access(task, sim->frame_table, sim->swap, vpn, is_write, sim->threshold);
    }
}

/* ------------------------------------------------------------------ */
/* Threads                                                             */
/* ------------------------------------------------------------------ */
typedef struct {
    sim_t *sim;
    int    id;
} worker_arg_t;

typedef struct {
    uint32_t busy_ms;       // tempo simulado em que o core esteve a executar
    uint32_t dispatches;    // quantas vezes uma PCB foi colocada neste core
    uint32_t bursts_done;   // bursts concluidos neste core
    uint32_t preemptions;
} core_stats_t;

static core_stats_t core_stats[MAX_CORES];

static void announce_thread(const char *what) {
    sim_log("thread %s iniciada: pthread_self=%lu tid=%ld pid=%d", what,
            (unsigned long)pthread_self(), sim_gettid(), (int)getpid());
}

/**
 * core_worker: simula um CORE. Cada thread tira uma PCB da ready_queue
 * (bloqueia numa variavel de condicao se estiver vazia), "executa-a" em ticks
 * de TICKS_MS ate ao fim do burst ou do quantum, e depois ou conclui o burst
 * (DONE + command_queue) ou devolve-a a ready_queue (preempcao).
 */
static void *core_worker(void *arg) {
    worker_arg_t *wa = arg;
    sim_t *sim = wa->sim;
    int id = wa->id;
    char name[16];
    snprintf(name, sizeof name, "core_worker_%d", id);
    sim_set_thread_name(name);
    announce_thread("core_worker");

    while (atomic_load(&sim->running)) {
        uint32_t quantum;
        char snap[256];
        pcb_t *pcb = sched_pick(&quantum, snap, sizeof snap);    // espera por trabalho
        if (!pcb) break;                                         // shutdown

        pcb->last_core = id;
        sim_set_current_pid(pcb->pid);
        core_stats[id].dispatches++;
        if (quantum == UINT32_MAX)
            sim_log("DISPATCH pid=%d nivel=%d restam %u ms (quantum: sem limite) | ready: %s",
                    pcb->pid, pcb->level, pcb->time_ms - pcb->ellapsed_time_ms, snap);
        else
            sim_log("DISPATCH pid=%d nivel=%d restam %u ms (quantum: %u ms) | ready: %s",
                    pcb->pid, pcb->level, pcb->time_ms - pcb->ellapsed_time_ms, quantum, snap);

        if (!pcb->pages_done) {              // so no primeiro dispatch de cada burst
            handle_pages(id, pcb, sim);
            pcb->pages_done = 1;
        }

        uint32_t used = 0;
        while (pcb->ellapsed_time_ms < pcb->time_ms && used < quantum &&
               atomic_load(&sim->running)) {
            usleep(TICKS_MS * 1000);
            pcb->ellapsed_time_ms += TICKS_MS;
            used += TICKS_MS;
        }
        core_stats[id].busy_ms += used;
        if (!atomic_load(&sim->running)) {
            enqueue_command(sim, pcb);       // shutdown a meio de um burst: a PCB e libertada no fim
            sim_set_current_pid(-1);
            break;
        }

        if (pcb->ellapsed_time_ms >= pcb->time_ms) {
            core_stats[id].bursts_done++;
            sim_log("DONE     pid=%d burst de %u ms concluido -> DONE + command_queue",
                    pcb->pid, pcb->time_ms);
            pcb->status = TASK_STOPPED;
            send_to_app(pcb, PROCESS_REQUEST_DONE, now_ms());
            enqueue_command(sim, pcb);       // ultima coisa que esta thread faz com a PCB
        } else {
            core_stats[id].preemptions++;
            sim_log("PREEMPT  pid=%d usou %u ms, restam %u ms -> volta a ready_queue",
                    pcb->pid, used, pcb->time_ms - pcb->ellapsed_time_ms);
            sched_enqueue(pcb, 1);           // ultima coisa que esta thread faz com a PCB
        }
        sim_set_current_pid(-1);
    }
    sim_log("thread terminou (tid=%ld)", sim_gettid());
    return NULL;
}

/** command_worker: aceita ligacoes e le RUN/BLOCK (check_new_commands). */
static void *command_worker(void *arg) {
    sim_t *sim = arg;
    sim_set_thread_name("command_worker");
    announce_thread("command_worker");
    while (atomic_load(&sim->running)) {
        check_new_commands(sim, now_ms());
        usleep(TICKS_MS * 1000);
    }
    sim_log("thread terminou (tid=%ld)", sim_gettid());
    return NULL;
}

/**
 * block_worker: processa o fim das operacoes BLOCK (check_blocked_queue).
 * Dorme numa variavel de condicao enquanto a blocked_queue esta vazia.
 */
static void *block_worker(void *arg) {
    sim_t *sim = arg;
    sim_set_thread_name("block_worker");
    announce_thread("block_worker");
    while (atomic_load(&sim->running)) {
        simlock_lock(&sim->blocked_lock);
        while (sim->blocked_queue.size == 0 && atomic_load(&sim->running))
            simlock_cond_wait(&sim->blocked_cond, &sim->blocked_lock, "blocked_queue.not_empty");
        simlock_unlock(&sim->blocked_lock);
        if (!atomic_load(&sim->running)) break;

        usleep(TICKS_MS * 1000);
        check_blocked_queue(sim, now_ms());
    }
    sim_log("thread terminou (tid=%ld)", sim_gettid());
    return NULL;
}

static int join_thread(pthread_t t, const char *name) {
#ifdef __linux__
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += 5;
    int rc = pthread_timedjoin_np(t, NULL, &ts);      // join com timeout (so Linux)
#else
    int rc = pthread_join(t, NULL);                   // macOS: sem timedjoin
#endif
    if (rc == 0) sim_log("[SHUTDOWN] join OK: %s terminou", name);
    else         sim_log("[SHUTDOWN] ERRO: %s nao terminou (rc=%d)", name, rc);
    return rc;
}

/* Numero de threads vivas deste processo (Linux: entradas de /proc/self/task). */
static int count_threads(void) {
#ifdef __linux__
    int n = 0;
    DIR *d = opendir("/proc/self/task");
    if (!d) return -1;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (e->d_name[0] == '.') continue;
        n++;
        char path[320], comm[32] = "?";
        snprintf(path, sizeof path, "/proc/self/task/%s/comm", e->d_name);
        FILE *f = fopen(path, "r");
        if (f) { if (fgets(comm, sizeof comm, f)) comm[strcspn(comm, "\n")] = '\0'; fclose(f); }
        sim_log("[SHUTDOWN]   thread viva: tid=%s nome=%s", e->d_name, comm);
    }
    closedir(d);
    return n;
#else
    return 1;      // macOS nao tem /proc: os joins bem sucedidos ja provam que as threads acabaram
#endif
}

int main(int argc, char *argv[]) {
    int num_vpages = 16;
    int num_pframes = 10;
    int min_pages_threshold = 3;
    int num_cores = 1;
    int quantum = 0;
    int seed = -1;

    int res = parse_args(argc, argv, &num_vpages, &num_pframes, &min_pages_threshold,
                         &num_cores, &quantum, &seed);
    if (res > 0) return EXIT_SUCCESS;
    if (res < 0) return EXIT_FAILURE;
    set_sched_quantum((uint32_t)quantum);

    setvbuf(stdout, NULL, _IOLBF, 0);       // linhas visiveis logo, mesmo com redirecionamento

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    printf("OSSIM: cores=%d, scheduler=%s, eviction=%s, vpages=%d, pframes=%d, threshold=%d\n",
           num_cores, get_sched_algo_str(), get_eviction_algo_str(), num_vpages, num_pframes,
           min_pages_threshold);

    sim_t sim;
    sim_init(&sim);
    sim.num_cores = num_cores;
    sim.threshold = min_pages_threshold;

    sim.frame_table = create_frame_table(num_pframes);
    if (sim.frame_table == NULL) {
        fprintf(stderr, "Failed to create frame table\n");
        return EXIT_FAILURE;
    }
    if (seed >= 0) set_random_seed((unsigned)seed);
    swap_hash_t swap = {0};
    swap_init(&swap);
    sim.swap = &swap;

    sim.server_fd = setup_server_socket(SOCKET_PATH);
    if (sim.server_fd < 0) {
        fprintf(stderr, "Failed to set up server socket\n");
        return EXIT_FAILURE;
    }
    printf("Scheduler server listening on %s...\n", SOCKET_PATH);
    reset_time();
    sched_init();

    sim_log("estruturas partilhadas por TODOS os %d core(s): 1 ready_queue (%s) e 1 frame table com 1 estrutura de substituicao (%s)",
            num_cores, get_sched_algo_str(), get_eviction_algo_str());

    /* ---- lancar as threads: 1 command_worker, 1 block_worker, N core_workers ---- */
    sim_log("main: pthread_self=%lu tid=%ld pid=%d -> a lancar %d core_worker(s) + command_worker + block_worker",
            (unsigned long)pthread_self(), sim_gettid(), (int)getpid(), num_cores);

    pthread_t th_cmd, th_blk, th_core[MAX_CORES];
    worker_arg_t args[MAX_CORES];
    if (pthread_create(&th_cmd, NULL, command_worker, &sim) != 0 ||
        pthread_create(&th_blk, NULL, block_worker, &sim) != 0) {
        perror("pthread_create");
        return EXIT_FAILURE;
    }
    for (int i = 0; i < num_cores; i++) {
        args[i].sim = &sim;
        args[i].id = i;
        if (pthread_create(&th_core[i], NULL, core_worker, &args[i]) != 0) {
            perror("pthread_create");
            return EXIT_FAILURE;
        }
    }

    while (keep_running) usleep(50 * 1000);      // a main so espera pelo sinal

    /* ---- shutdown ordenado ----
     * 1. running = 0 (as threads que estao a "executar" saem no proximo tick);
     * 2. acordar quem dorme em variaveis de condicao (ready_queue e blocked_queue);
     * 3. join de TODAS as threads (com timeout: se alguma ficar presa, e dito);
     * 4. confirmar em /proc/self/task que so resta a main. */
    sim_log("[SHUTDOWN] sinal recebido: a terminar as %d threads", num_cores + 2);
    atomic_store(&sim.running, 0);
    sched_shutdown();                                    // broadcast: acorda os core_workers
    simlock_lock(&sim.blocked_lock);
    simcond_broadcast(&sim.blocked_cond, "blocked_queue.not_empty");   // acorda o block_worker
    simlock_unlock(&sim.blocked_lock);

    int stuck = 0;
    stuck += join_thread(th_cmd, "command_worker");
    stuck += join_thread(th_blk, "block_worker");
    for (int i = 0; i < num_cores; i++) {
        char nm[24];
        snprintf(nm, sizeof nm, "core_worker_%d", i);
        stuck += join_thread(th_core[i], nm);
    }
    int alive = count_threads();
    sim_log("[SHUTDOWN] threads vivas depois dos joins: %d (esperado: 1 = so a main)%s", alive,
            (alive == 1 && !stuck) ? " -> OK, nenhuma thread ficou viva" : " -> ATENCAO");

    uint32_t total = now_ms();
    printf("[RESUMO] tempo total do simulador: %u ms; cores=%d; escalonador=%s\n",
           total, num_cores, get_sched_algo_str());
    for (int i = 0; i < num_cores; i++)
        printf("[RESUMO] core_worker_%d: dispatches=%u bursts=%u preempcoes=%u ocupado=%u ms (%.1f%%)\n",
               i, core_stats[i].dispatches, core_stats[i].bursts_done, core_stats[i].preemptions,
               core_stats[i].busy_ms, total ? 100.0 * core_stats[i].busy_ms / total : 0.0);
    vm_print_summary();

    printf("[Scheduler] Cleaning up and shutting down...\n");
    close(sim.server_fd);
    unlink(SOCKET_PATH);
    sim_destroy_queues(&sim);
    destroy_swap(&swap);
    destroy_frame_table(sim.frame_table);
    printf("[Scheduler] Shutdown complete.\n");
    return 0;
}
