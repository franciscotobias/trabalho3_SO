#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <stddef.h>
#include <stdint.h>
#include "pcb.h"

// Time-slice por omissao do RR (500 ms) e quantum base do MLFQ (100 ms).
#define TIME_SLICE_MS      500
#define MLFQ_BASE_QUANTUM  100
// MLFQ: 3 niveis, quantum = base, 2*base, 4*base. Boost periodico contra starvation.
#define MLFQ_LEVELS        3
#define MLFQ_BOOST_MS      2000

// Escalonadores disponiveis (SCHED_FIFO/SCHED_RR ja existem em <sched.h>, dai o prefixo ALGO).
typedef enum {
    SCHED_ALGO_FIFO = 0,
    SCHED_ALGO_RR,
    SCHED_ALGO_MLFQ,
} sched_algo_en;

int  set_sched_algo(const char *name);   // -1 se o nome for invalido
const char *get_sched_algo_str(void);
void set_sched_quantum(uint32_t ms);     // 0 = valor por omissao do algoritmo

/**
 * A ready_queue e partilhada por todas as threads core_worker (consumidoras) e
 * pelo command_worker / core_workers (produtores). Tem um mutex e uma variavel
 * de condicao: os cores dormem em pthread_cond_wait enquanto nao ha trabalho.
 */
void sched_init(void);
void sched_shutdown(void);               // acorda todos os cores; sched_pick passa a devolver NULL

/** Poe uma PCB na ready_queue e acorda UM core. preempted=1 => gastou o quantum todo. */
void sched_enqueue(pcb_t *pcb, int preempted);

/**
 * Bloqueia ate haver uma PCB pronta (ou shutdown => NULL). Devolve a PCB escolhida
 * pelo algoritmo, o seu quantum (UINT32_MAX = sem preempcao) e uma descricao do
 * estado da ready_queue DEPOIS da escolha (para o log).
 */
/** Shutdown: tira uma PCB qualquer da ready_queue (NULL se vazia), para a libertar. */
pcb_t *sched_drain_one(void);

pcb_t *sched_pick(uint32_t *quantum_ms, char *snapshot, size_t snaplen);

#endif //SCHEDULER_H
