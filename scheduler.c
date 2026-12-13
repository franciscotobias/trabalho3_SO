#include "scheduler.h"

#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>

#include "msg.h"
#include "queue.h"

static const char *SCHED_NAMES[] = { "FIFO", "RR", "MLFQ", NULL };
static sched_algo_en sched_algo = SCHED_ALGO_FIFO;
static uint32_t quantum_base_ms = 0;          // 0 => omissao do algoritmo

int set_sched_algo(const char *name) {
    for (int i = 0; SCHED_NAMES[i] != NULL; i++) {
        if (strcasecmp(SCHED_NAMES[i], name) == 0) {
            sched_algo = (sched_algo_en) i;
            return sched_algo;
        }
    }
    return -1;
}

const char *get_sched_algo_str(void) {
    return SCHED_NAMES[sched_algo];
}

void set_sched_quantum(uint32_t ms) { quantum_base_ms = ms; }

static uint32_t base_quantum(void) {
    if (quantum_base_ms) return quantum_base_ms;
    return sched_algo == SCHED_ALGO_MLFQ ? MLFQ_BASE_QUANTUM : TIME_SLICE_MS;
}

/* ------------------------------------------------------------------ */
/* ready_queue partilhada                                              */
/*   FIFO / RR : so se usa levels[0]                                   */
/*   MLFQ      : levels[0] (mais prioritario) ... levels[LEVELS-1]     */
/* ------------------------------------------------------------------ */
typedef struct {
    queue_t levels[MLFQ_LEVELS];
    ssize_t size;                  // total de PCBs em todos os niveis
    simlock_t lock;                // exclusao mutua sobre levels[] e size (rank 12)
    pthread_cond_t  not_empty;     // sincronizacao: "existe um comando na ready_queue"
    int shutdown;
    uint32_t last_boost_ms;
} ready_queue_t;

/* UMA so ready_queue (e, no MLFQ, uma so hierarquia de niveis) para TODOS os cores. */
static ready_queue_t rq = {
    .not_empty = PTHREAD_COND_INITIALIZER,
};

void sched_init(void) {
    simlock_init(&rq.lock, "ready_queue", RANK_READY);
    rq.size = 0;
    rq.shutdown = 0;
    rq.last_boost_ms = now_ms();
}

void sched_shutdown(void) {
    simlock_lock(&rq.lock);
    rq.shutdown = 1;
    simcond_broadcast(&rq.not_empty, "ready_queue.not_empty");   // acorda TODOS os cores
    simlock_unlock(&rq.lock);
}

void sched_enqueue(pcb_t *pcb, int preempted) {
    simlock_lock(&rq.lock);

    if (sched_algo == SCHED_ALGO_MLFQ) {
        // Gastou o quantum todo -> desce um nivel. Se o burst acabou antes do
        // quantum (ou bloqueou) mantem o nivel (favorece os interativos).
        if (preempted && pcb->level < MLFQ_LEVELS - 1) pcb->level++;
    } else {
        pcb->level = 0;
    }
    enqueue_pcb(&rq.levels[pcb->level], pcb);
    rq.size++;

    simcond_signal(&rq.not_empty, "ready_queue.not_empty");   // ha trabalho: acorda um core
    simlock_unlock(&rq.lock);
}

pcb_t *sched_drain_one(void) {
    simlock_lock(&rq.lock);
    pcb_t *p = NULL;
    for (int l = 0; l < MLFQ_LEVELS && !p; l++) p = dequeue_pcb(&rq.levels[l]);
    if (p) rq.size--;
    simlock_unlock(&rq.lock);
    return p;
}

static void describe_locked(char *buf, size_t len) {
    size_t off = 0;
    buf[0] = '\0';
    int nl = sched_algo == SCHED_ALGO_MLFQ ? MLFQ_LEVELS : 1;
    for (int l = 0; l < nl; l++) {
        if (nl > 1) off += (size_t)snprintf(buf + off, len - off, "%sQ%d:", l ? " | " : "", l);
        for (queue_elem_t *e = rq.levels[l].head; e && off + 16 < len; e = e->next)
            off += (size_t)snprintf(buf + off, len - off, " %d", e->pcb->pid);
    }
    if (rq.size == 0) snprintf(buf, len, "vazia");
}

/* MLFQ: devolve tudo ao nivel 0 (a ordem relativa e mantida). */
static void boost_locked(uint32_t now) {
    rq.last_boost_ms = now;
    int moved = 0;
    for (int l = 1; l < MLFQ_LEVELS; l++) {
        pcb_t *p;
        while ((p = dequeue_pcb(&rq.levels[l])) != NULL) {
            p->level = 0;
            enqueue_pcb(&rq.levels[0], p);
            moved++;
        }
    }
    if (moved) sim_log("MLFQ boost: %d processo(s) voltam ao nivel 0", moved);
}

pcb_t *sched_pick(uint32_t *quantum_ms, char *snapshot, size_t snaplen) {
    simlock_lock(&rq.lock);
    while (rq.size == 0 && !rq.shutdown)
        simlock_cond_wait(&rq.not_empty, &rq.lock, "ready_queue.not_empty");   // liberta o lock enquanto dorme

    if (rq.shutdown) {
        simlock_unlock(&rq.lock);
        return NULL;
    }

    if (sched_algo == SCHED_ALGO_MLFQ) {
        uint32_t now = now_ms();
        if (now - rq.last_boost_ms >= MLFQ_BOOST_MS) boost_locked(now);
    }

    pcb_t *pcb = NULL;
    for (int l = 0; l < MLFQ_LEVELS && !pcb; l++)
        pcb = dequeue_pcb(&rq.levels[l]);
    rq.size--;

    switch (sched_algo) {
        case SCHED_ALGO_FIFO: *quantum_ms = UINT32_MAX; break;                       // nao preemptivo
        case SCHED_ALGO_RR:   *quantum_ms = base_quantum(); break;
        case SCHED_ALGO_MLFQ: *quantum_ms = base_quantum() << pcb->level; break;     // base, 2x, 4x
    }
    if (snapshot) describe_locked(snapshot, snaplen);

    simlock_unlock(&rq.lock);
    return pcb;
}
