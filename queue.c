#define _GNU_SOURCE
#include "queue.h"

#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <errno.h>
#include <sys/socket.h>
#include <sys/un.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif

#include "debug.h"
#include "scheduler.h"
#include "virtmem.h"

static uint32_t PID = 0;
static uint32_t start_time_ms = 0;

void reset_time(void) {
    start_time_ms = 0;
    start_time_ms = now_ms();
}

uint32_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ((uint32_t)(uint64_t)ts.tv_sec * 1000
         + (uint64_t)ts.tv_nsec / 1000000) - start_time_ms;
}

void sim_init(sim_t *sim) {
    memset(sim, 0, sizeof(*sim));
    simlock_init(&sim->command_lock, "command_queue", RANK_COMMAND);
    simlock_init(&sim->blocked_lock, "blocked_queue", RANK_BLOCKED);
    pthread_cond_init(&sim->blocked_cond, NULL);
    atomic_init(&sim->running, 1);
}

pcb_t *new_pcb(pid_t pid, uint32_t sockfd, uint32_t time_ms) {
    pcb_t *new_task = malloc(sizeof(pcb_t));
    if (!new_task) return NULL;

    new_task->pid = pid;
    new_task->status = TASK_COMMAND;
    new_task->slice_start_ms = 0;
    new_task->sockfd = sockfd;
    new_task->time_ms = time_ms;
    new_task->ellapsed_time_ms = 0;
    new_task->last_update_time_ms = 0;
    new_task->level = 0;
    new_task->pages_done = 0;
    new_task->last_core = -1;

    new_task->requested_pages.count = 0;
    for (int i = 0; i < MAX_PAGES; i++) new_task->requested_pages.ids[i] = 0;
    if (create_page_table(&new_task->page_table, MAX_PAGES) < 0) {
        free(new_task);
        return NULL;
    }
    return new_task;
}

int enqueue_pcb(queue_t* q, pcb_t* task) {
    queue_elem_t* elem = malloc(sizeof(queue_elem_t));
    if (!elem) return 0;

    elem->pcb = task;
    elem->next = NULL;

    if (q->tail) {
        q->tail->next = elem;
    } else {
        q->head = elem;
    }
    q->tail = elem;
    q->size++;
    return 1;
}

pcb_t* dequeue_pcb(queue_t* q) {
    if (!q || !q->head) return NULL;

    queue_elem_t* node = q->head;
    pcb_t* task = node->pcb;

    q->head = node->next;
    if (!q->head)
        q->tail = NULL;

    free(node);
    q->size--;
    return task;
}

queue_elem_t *remove_queue_elem(queue_t* q, queue_elem_t* elem) {
    queue_elem_t* it = q->head;
    queue_elem_t* prev = NULL;
    while (it != NULL) {
        if (it == elem) {
            if (prev) {
                prev->next = it->next;
            } else {
                q->head = it->next;
            }
            if (it == q->tail) {
                q->tail = prev;
            }
            q->size--;
            return it;
        }
        prev = it;
        it = it->next;
    }
    printf("Queue element not found in queue\n");
    return NULL;
}

/**
 * @brief Set up the server socket for the scheduler.
 *
 * Creates a UNIX domain socket, binds it to SOCKET_PATH, sets it to listen and
 * to non-blocking mode.
 *
 * @return the server file descriptor on success, or -1 on failure
 */
int setup_server_socket(const char *socket_path) {
    int server_fd;
    struct sockaddr_un addr;

    unlink(socket_path);

    if ((server_fd = socket(AF_UNIX, SOCK_STREAM, 0)) < 0) {
        perror("socket");
        return -1;
    }

    memset(&addr, 0, sizeof(struct sockaddr_un));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, SOCKET_PATH, sizeof(addr.sun_path) - 1);

    if (bind(server_fd, (struct sockaddr *) &addr, sizeof(struct sockaddr_un)) < 0) {
        perror("bind");
        close(server_fd);
        return -1;
    }

    if (listen(server_fd, MAX_CLIENTS) < 0) {
        perror("listen");
        close(server_fd);
        return -1;
    }

    int flags = fcntl(server_fd, F_GETFL, 0);
    if (flags != -1) {
        if (fcntl(server_fd, F_SETFL, flags | O_NONBLOCK) == -1) {
            perror("fcntl: set non-blocking");
        }
    }
    return server_fd;
}

/**
 * When using read() we can get partial reads, so loop until the full message arrives.
 * @return bytes read, 0 if no data available (non-blocking), -1 on error / peer closed
 */
ssize_t receive_msg(int sockfd, void *msg, ssize_t msg_len) {
    ssize_t want = msg_len;
    ssize_t off = 0;

    while (off < want) {
        ssize_t n = read(sockfd, ((char*)msg) + off, want - off);
        if (n > 0) {
            off += n;
            if (off == want) return off;
        }
        if (n == 0)  return -1; // peer closed
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;
            perror("read");
            return -1;
        }
    }
    return off;
}

/* ------------------------------------------------------------------ */
/* Insercao sincronizada nas filas                                     */
/* ------------------------------------------------------------------ */
void enqueue_command(sim_t *sim, pcb_t *pcb) {
    simlock_lock(&sim->command_lock);
    enqueue_pcb(&sim->command_queue, pcb);
    simlock_unlock(&sim->command_lock);
}

void enqueue_blocked(sim_t *sim, pcb_t *pcb) {
    simlock_lock(&sim->blocked_lock);
    enqueue_pcb(&sim->blocked_queue, pcb);
    simcond_signal(&sim->blocked_cond, "blocked_queue.not_empty");   // acorda o block_worker
    simlock_unlock(&sim->blocked_lock);
}

void free_pcb(pcb_t *pcb) {
    if (!pcb) return;
    free(pcb->page_table.ptes);
    close(pcb->sockfd);
    free(pcb);
}

/* Shutdown: liberta as PCBs que ficaram nas filas (as threads ja terminaram). */
void sim_destroy_queues(sim_t *sim) {
    pcb_t *p;
    int n = 0;
    while ((p = dequeue_pcb(&sim->command_queue)) != NULL) { free_pcb(p); n++; }
    while ((p = dequeue_pcb(&sim->blocked_queue)) != NULL) { free_pcb(p); n++; }
    while ((p = sched_drain_one()) != NULL)                { free_pcb(p); n++; }
    sim_log("shutdown: %d PCB(s) libertadas das filas", n);
}

int send_to_app(pcb_t *pcb, process_request_t request, uint32_t time_ms) {
    msg_t msg = { .pid = pcb->pid, .request = request, .time_ms = time_ms };
    if (write(pcb->sockfd, &msg, sizeof(msg_t)) != sizeof(msg_t)) {
        perror("write");
        return -1;
    }
    return 0;
}

/* ------------------------------------------------------------------ */
/* command_worker: aceitar ligacoes e ler RUN / BLOCK                  */
/* ------------------------------------------------------------------ */
typedef struct {
    pcb_t *pcb;
    msg_t  msg;
    int    closed;
} cmd_item_t;

/**
 * @brief Uma iteracao do command_worker.
 *
 * 1. Aceita novas ligacoes -> novas PCBs na command_queue.
 * 2. Percorre a command_queue (COM o command_lock) e RETIRA as PCBs que tem uma
 *    mensagem pronta (ou cuja ligacao fechou) para uma lista local.
 * 3. Larga o command_lock e so entao encaminha cada PCB: ready_queue (RUN) ou
 *    blocked_queue (BLOCK). Assim nunca se seguram dois locks ao mesmo tempo.
 *
 * IMPORTANTE: o ACK tem de ser enviado ANTES de a PCB entrar na ready/blocked
 * queue. Se fosse depois, outra thread (core_worker / block_worker) podia
 * enviar o DONE primeiro e a aplicacao receberia DONE antes de ACK.
 */
void check_new_commands(sim_t *sim, uint32_t current_time_ms)
{
    // 1. Accept new client connections
    int client_fd;
    do {
        client_fd = accept(sim->server_fd, NULL, NULL);
        if (client_fd < 0) {
            if (errno == EMFILE || errno == ENFILE) {
                perror("accept: too many fds");
                break;
            }
            if (errno == EINTR)        continue;
            if (errno == ECONNABORTED) continue;
            if ((errno != EAGAIN) && (errno != EWOULDBLOCK)) {
                perror("accept");
            }
            break;
        }
        int flags = fcntl(client_fd, F_GETFL, 0);
        if (flags != -1) {
            if (fcntl(client_fd, F_SETFL, flags | O_NONBLOCK) == -1) {
                perror("fcntl: set non-blocking");
            }
        }
        int fdflags = fcntl(client_fd, F_GETFD, 0);
        if (fdflags != -1) {
            fcntl(client_fd, F_SETFD, fdflags | FD_CLOEXEC);
        }

        pcb_t *pcb = new_pcb(++PID, client_fd, 0);
        if (!pcb) { close(client_fd); continue; }
        sim_log("nova ligacao fd=%d -> command_queue", client_fd);
        enqueue_command(sim, pcb);
    } while (client_fd > 0);

    // 2. Walk the COMMAND queue (com lock) e retirar o que tem trabalho
    cmd_item_t batch[MAX_CLIENTS];
    int nb = 0;

    simlock_lock(&sim->command_lock);
    queue_elem_t *elem = sim->command_queue.head;
    while (elem != NULL && nb < MAX_CLIENTS) {
        queue_elem_t *next = elem->next;
        pcb_t *pcb = elem->pcb;
        msg_t msg;

        ssize_t n = receive_msg(pcb->sockfd, &msg, sizeof(msg_t));
        if (n != 0) {
            remove_queue_elem(&sim->command_queue, elem);
            free(elem);
            batch[nb].pcb = pcb;
            batch[nb].msg = msg;
            batch[nb].closed = (n < 0);
            nb++;
        }
        elem = next;
    }
    simlock_unlock(&sim->command_lock);

    // 3. Encaminhar, ja sem o command_lock
    for (int i = 0; i < nb; i++) {
        pcb_t *pcb = batch[i].pcb;
        msg_t *msg = &batch[i].msg;
        sim_set_current_pid(pcb->pid);

        if (batch[i].closed) {
            sim_log("ligacao fechada pid=%d (fd=%d): a libertar memoria", pcb->pid, pcb->sockfd);
            free_pages(sim->frame_table, sim->swap, pcb);     // frame_table(20) -> pt(21) -> swap(30)
            free_pcb(pcb);
            sim_set_current_pid(-1);
            continue;
        }
        if (pcb->pid != msg->pid) {          // primeiro pedido: o pid passa a ser o da aplicacao
            char nm[32];
            pcb->pid = msg->pid;
            sim_set_current_pid(pcb->pid);
            snprintf(nm, sizeof nm, "pt_P%d", pcb->pid);
            simlock_rename(&pcb->page_table.lock, nm);
        }

        if (msg->request == PROCESS_REQUEST_RUN) {
            pcb->pid = msg->pid;
            pcb->time_ms = msg->time_ms;
            pcb->ellapsed_time_ms = 0;
            pcb->status = TASK_RUNNING;
            pcb->requested_pages = msg->pages;
            pcb->pages_done = 0;

            send_to_app(pcb, PROCESS_REQUEST_ACK, current_time_ms);     // ACK primeiro
            sim_log("RUN   pid=%d cpu=%u ms paginas=%u -> ready_queue", pcb->pid,
                    pcb->time_ms, pcb->requested_pages.count);
            sched_enqueue(pcb, 0);                                       // depois ready_queue

        } else if (msg->request == PROCESS_REQUEST_BLOCK) {
            pcb->pid = msg->pid;
            pcb->time_ms = msg->time_ms;
            pcb->status = TASK_BLOCKED;

            send_to_app(pcb, PROCESS_REQUEST_ACK, current_time_ms);     // ACK primeiro
            sim_log("BLOCK pid=%d io=%u ms -> blocked_queue", pcb->pid, pcb->time_ms);
            enqueue_blocked(sim, pcb);                                   // depois blocked_queue

        } else {
            sim_log("mensagem inesperada de pid=%d (request=%d)", pcb->pid, msg->request);
            enqueue_command(sim, pcb);
        }
        sim_set_current_pid(-1);
    }
}

/* ------------------------------------------------------------------ */
/* block_worker: fim das operacoes de bloqueio                         */
/* ------------------------------------------------------------------ */
/**
 * @brief Uma iteracao do block_worker (chamada uma vez por tick).
 *
 * Com o blocked_lock decrementa o tempo restante de cada PCB e retira as que
 * terminaram. Depois de largar o lock envia DONE e passa-as para a command_queue.
 */
void check_blocked_queue(sim_t *sim, uint32_t current_time_ms) {
    pcb_t *done[MAX_CLIENTS];
    int nd = 0;

    simlock_lock(&sim->blocked_lock);
    queue_elem_t *elem = sim->blocked_queue.head;
    while (elem != NULL) {
        queue_elem_t *next = elem->next;
        pcb_t *pcb = elem->pcb;

        if (pcb->last_update_time_ms < current_time_ms) {
            if (pcb->time_ms > TICKS_MS) pcb->time_ms -= TICKS_MS;
            else                         pcb->time_ms = 0;
        }

        if (pcb->time_ms == 0 && nd < MAX_CLIENTS) {
            remove_queue_elem(&sim->blocked_queue, elem);
            free(elem);
            done[nd++] = pcb;
        }
        elem = next;
    }
    simlock_unlock(&sim->blocked_lock);

    for (int i = 0; i < nd; i++) {
        pcb_t *pcb = done[i];
        sim_set_current_pid(pcb->pid);
        send_to_app(pcb, PROCESS_REQUEST_DONE, current_time_ms);
        pcb->status = TASK_COMMAND;
        pcb->last_update_time_ms = current_time_ms;
        sim_log("fim do BLOCK pid=%d -> DONE enviado, volta a command_queue", pcb->pid);
        enqueue_command(sim, pcb);
        sim_set_current_pid(-1);
    }
}
