#ifndef QUEUE_H
#define QUEUE_H
#include <stdint.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sys/types.h>

#define MAX_CLIENTS 128

#include "simsync.h"
#include "pcb.h"
#include "virtmem_types.h"

/* ------------------------------------------------------------------ */
/* Filas simples (SEM sincronizacao propria)                           */
/* Quem as usa tem de segurar o lock da fila a que pertencem.          */
/* ------------------------------------------------------------------ */
typedef struct queue_elem_st queue_elem_t;

typedef struct queue_elem_st {
    pcb_t *pcb;
    struct queue_elem_st *next;
} queue_elem_t;

typedef struct queue_st  {
    queue_elem_t* head;
    queue_elem_t* tail;
    ssize_t size;
} queue_t;

/* ------------------------------------------------------------------ */
/* Estado partilhado do simulador (command_queue e blocked_queue).     */
/* A ready_queue vive em scheduler.c (tem o seu proprio lock + cond).  */
/*                                                                     */
/* Regra de locks: NUNCA se seguram dois destes locks ao mesmo tempo.  */
/* Uma PCB sai de uma fila (lock A), o lock A e libertado, e so depois */
/* entra noutra (lock B). Assim nao pode haver deadlock.               */
/* ------------------------------------------------------------------ */
typedef struct sim_st {
    queue_t command_queue;
    simlock_t command_lock;            // rank 10

    queue_t blocked_queue;
    simlock_t blocked_lock;            // rank 11
    pthread_cond_t  blocked_cond;      // block_worker espera aqui por PCBs bloqueadas

    int server_fd;
    frame_table_t *frame_table;        // locks proprios (frame_table / pt / swap), ver simsync.h
    swap_hash_t   *swap;
    int threshold;
    int num_cores;

    atomic_int running;                // 0 => todas as threads terminam
} sim_t;

void sim_init(sim_t *sim);

uint32_t now_ms(void);
void reset_time(void);

pcb_t *new_pcb(int32_t pid, uint32_t sockfd, uint32_t time_ms);

void free_pcb(pcb_t *pcb);                 // liberta PTEs, fecha o socket e a PCB
void sim_destroy_queues(sim_t *sim);       // shutdown: liberta todas as PCBs que sobraram

/** Primitivas NAO sincronizadas: o chamador segura o lock da fila. */
int enqueue_pcb(queue_t* q, pcb_t* task);
pcb_t* dequeue_pcb(queue_t* q);
queue_elem_t *remove_queue_elem(queue_t* q, queue_elem_t* elem);

/** Versoes sincronizadas (lock + enqueue + signal). */
void enqueue_command(sim_t *sim, pcb_t *pcb);
void enqueue_blocked(sim_t *sim, pcb_t *pcb);

/** Envia uma mensagem (ACK / DONE) a aplicacao. */
int send_to_app(pcb_t *pcb, process_request_t request, uint32_t time_ms);

/** Corpo de uma iteracao do command_worker. */
void check_new_commands(sim_t *sim, uint32_t current_time_ms);

/** Corpo de uma iteracao do block_worker. */
void check_blocked_queue(sim_t *sim, uint32_t current_time_ms);

ssize_t receive_msg(int sockfd, void *msg, ssize_t msg_len);

int setup_server_socket(const char *socket_path);
#endif //QUEUE_H
