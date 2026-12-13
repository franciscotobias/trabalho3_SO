#define _GNU_SOURCE
#include "simsync.h"

#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif

#include "queue.h"        // now_ms()
#include "scheduler.h"    // get_sched_algo_str()
#include "virtmem.h"      // get_eviction_algo_str()

static pthread_mutex_t out_lock = PTHREAD_MUTEX_INITIALIZER;   // folha
static atomic_int lock_log_on = 1;

#define MAX_HELD 8
static __thread char thr_name[24] = "main";
static __thread int  cur_pid = -1;
static __thread simlock_t *held[MAX_HELD];
static __thread int nheld = 0;

void simsync_set_lock_log(int on) { atomic_store(&lock_log_on, on); }

void sim_set_thread_name(const char *name) {
    strncpy(thr_name, name, sizeof(thr_name) - 1);
    thr_name[sizeof(thr_name) - 1] = '\0';
#ifdef __linux__
    pthread_setname_np(pthread_self(), thr_name);    // aparece em "ps -T" / "top -H"
#endif
}

void sim_set_current_pid(int pid) { cur_pid = pid; }

long sim_gettid(void) {
#ifdef __linux__
    return (long)syscall(SYS_gettid);
#else
    return (long)(uintptr_t)pthread_self();
#endif
}

static void held_str(char *buf, size_t n) {
    size_t off = 0;
    buf[0] = '\0';
    if (nheld == 0) { snprintf(buf, n, "-"); return; }
    for (int i = 0; i < nheld && off < n; i++)
        off += (size_t)snprintf(buf + off, n - off, "%s%s", i ? ">" : "", held[i]->name);
}

static void make_prefix(char *buf, size_t n) {
    char h[192], p[16];
    held_str(h, sizeof h);
    if (cur_pid >= 0) snprintf(p, sizeof p, "%d", cur_pid);
    else              snprintf(p, sizeof p, "-");
    snprintf(buf, n, "[%s][t=%6u ms][VM=%s][SCHED=%s][LOCKS=%s][P=%s]",
             thr_name, now_ms(), get_eviction_algo_str(), get_sched_algo_str(), h, p);
}

void sim_log(const char *fmt, ...) {
    char msg[1024], pre[384];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    make_prefix(pre, sizeof pre);
    pthread_mutex_lock(&out_lock);
    printf("%s %s\n", pre, msg);
    pthread_mutex_unlock(&out_lock);
}

/* Cada linha do texto recebe o prefixo; as linhas de uma chamada saem juntas. */
void sim_printf(const char *fmt, ...) {
    char buf[4096], pre[384];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    make_prefix(pre, sizeof pre);
    pthread_mutex_lock(&out_lock);
    char *line = buf;
    while (*line) {
        char *nl = strchr(line, '\n');
        if (nl) *nl = '\0';
        printf("%s %s\n", pre, line);
        if (!nl) break;
        line = nl + 1;
    }
    pthread_mutex_unlock(&out_lock);
}

/* ------------------------------------------------------------------ */
static void lock_event(const char *fmt, const char *name, const char *extra) {
    if (atomic_load(&lock_log_on)) sim_log(fmt, name, extra);
}

void simlock_init(simlock_t *l, const char *name, int rank) {
    pthread_mutex_init(&l->m, NULL);
    snprintf(l->name, sizeof l->name, "%s", name);
    l->rank = rank;
}

void simlock_rename(simlock_t *l, const char *name) {
    snprintf(l->name, sizeof l->name, "%s", name);
}

void simlock_lock(simlock_t *l) {
    if (nheld > 0 && held[nheld - 1]->rank >= l->rank) {
        char h[192];
        held_str(h, sizeof h);
        fprintf(stderr, "ERRO DE ORDEM DE LOCKS: a pedir '%s' (rank %d) com [%s] seguro (rank %d)\n",
                l->name, l->rank, h, held[nheld - 1]->rank);
        abort();
    }
    lock_event("Lock de %s: PEDIR%s", l->name, "");
    pthread_mutex_lock(&l->m);
    if (nheld < MAX_HELD) held[nheld++] = l;
    lock_event("Lock de %s: ADQUIRIDO%s", l->name, "");
}

static void held_remove(simlock_t *l) {
    for (int i = nheld - 1; i >= 0; i--) {
        if (held[i] == l) {
            for (int j = i + 1; j < nheld; j++) held[j - 1] = held[j];
            nheld--;
            return;
        }
    }
}

void simlock_unlock(simlock_t *l) {
    lock_event("Lock de %s: LIBERTAR%s", l->name, "");
    held_remove(l);
    pthread_mutex_unlock(&l->m);
}

void simlock_cond_wait(pthread_cond_t *c, simlock_t *l, const char *cond_name) {
    lock_event("Lock de %s: espera na condicao %s (o lock e libertado enquanto dorme)", l->name, cond_name);
    held_remove(l);
    pthread_cond_wait(c, &l->m);
    if (nheld < MAX_HELD) held[nheld++] = l;
    lock_event("Lock de %s: acordou da condicao %s e voltou a ser adquirido", l->name, cond_name);
}

void simcond_signal(pthread_cond_t *c, const char *cond_name) {
    lock_event("condicao %s: SIGNAL (acorda uma thread)%s", cond_name, "");
    pthread_cond_signal(c);
}

void simcond_broadcast(pthread_cond_t *c, const char *cond_name) {
    lock_event("condicao %s: BROADCAST (acorda todas)%s", cond_name, "");
    pthread_cond_broadcast(c);
}
