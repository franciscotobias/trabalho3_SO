#ifndef SIMSYNC_H
#define SIMSYNC_H
/*
 * Locks "instrumentados" + log padronizado do simulador.
 *
 * HIERARQUIA DE LOCKS (so se pode adquirir um lock de rank MAIOR do que o
 * ultimo que a thread ja segura; o simlock_lock verifica isto em runtime e
 * faz abort() se for violado -> impossivel ter um deadlock por ordem):
 *
 *   10 command_queue   11 blocked_queue   12 ready_queue     (filas: nunca aninhadas)
 *   20 frame_table     (frames, free stack, estrutura de evicao UNICA, relogio)
 *   21 pt_P<pid>       (tabela de paginas de UM processo; so um de cada vez)
 *   30 swap
 *
 * O mutex do stdout (out_lock) e uma folha: nunca se adquire nada com ele seguro.
 */
#include <pthread.h>

#define RANK_COMMAND 10
#define RANK_BLOCKED 11
#define RANK_READY   12
#define RANK_FRAMES  20
#define RANK_PT      21
#define RANK_SWAP    30

typedef struct simlock_st {
    pthread_mutex_t m;
    char name[32];
    int  rank;
} simlock_t;

void simlock_init(simlock_t *l, const char *name, int rank);
void simlock_rename(simlock_t *l, const char *name);   // so com o lock livre e nao publicado
void simlock_lock(simlock_t *l);
void simlock_unlock(simlock_t *l);

/* Variaveis de condicao (com log). O lock tem de estar seguro, como no pthread. */
void simlock_cond_wait(pthread_cond_t *c, simlock_t *l, const char *cond_name);
void simcond_signal(pthread_cond_t *c, const char *cond_name);
void simcond_broadcast(pthread_cond_t *c, const char *cond_name);

void simsync_set_lock_log(int on);     // 0 = nao imprime as linhas "Lock de ..."

/* ---- log: [thread][t=ms][VM=..][SCHED=..][LOCKS=..][P=..] mensagem ---- */
void sim_set_thread_name(const char *name);
void sim_set_current_pid(int pid);     // processo que esta a ser servido por esta thread (-1 = nenhum)
void sim_log(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
void sim_printf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));  // multi-linha
long sim_gettid(void);

#endif
