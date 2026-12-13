#include "virtmem_types.h"
#include "virtmem.h"

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <pthread.h>
#include <stdatomic.h>

#include "queue.h"
#include "simsync.h"

/* Todos os printf deste ficheiro passam a levar o prefixo padrao
 * [thread][t][VM][SCHED][LOCKS][P] (ver simsync.c). */
#define printf sim_printf

/* ESTRATEGIA DE LOCKS DA MEMORIA VIRTUAL (hierarquia em simsync.h):
 *   frame_table(20) : frames[], free stack e a ESTRUTURA DE EVICAO UNICA (um so relogio / LRU / ...
 *                     para todos os cores). So se segura numa FALTA de pagina.
 *   pt_P<pid>(21)   : PTEs de um processo. Um HIT so segura este lock (nao toca na frame_table).
 *                     Na evicao adquire-se o da vitima, mas sempre um de cada vez e sempre
 *                     DEPOIS da frame_table; nunca se pede a frame_table com um pt seguro.
 *   swap(30)        : hash da swap, sempre o ultimo.
 * Contadores: atomicos (sem lock). */

const char* eviction_algo_str[] = { "FIFO", "RANDOM", "LRU", "NRU", "CLOCK", NULL };

static eviction_algo_en eviction_algo = FIFO;

static atomic_int npageacc = 0;
static atomic_int npagefaults = 0;
static atomic_int nswapin = 0;
static atomic_int nswapout = 0;
/* Relogio logico: distingue acessos feitos no mesmo milissegundo. */
static atomic_uint access_sequence = 0;

/* Tabela de frames em uso na evicção atual (para o NRU ler o bit M = dirty).
 * É preenchida em page_eviction() antes de chamar evict(). */
static frame_table_t *evict_ft = NULL;   // so e escrita/lida com o lock da frame_table seguro

/* Bits R / last_access / M de uma frame (atomicos: os hits atualizam-nos sem o lock da frame_table). */
static inline int fr_ref(uint32_t pfn) { return evict_ft ? atomic_load(&evict_ft->frames[pfn].ref) : 0; }
static inline void fr_set_ref(uint32_t pfn, int r) { if (evict_ft) atomic_store(&evict_ft->frames[pfn].ref, (uint8_t)r); }
static inline uint32_t fr_last(uint32_t pfn) { return evict_ft ? atomic_load(&evict_ft->frames[pfn].last_access) : 0; }
static int frame_vpn(uint32_t pfn);   // definida mais abaixo
static void print_clock(const array_t *a, int hand, int hole, int mark, const char *titulo);

/* CLOCK: posicao (na lista) onde a ultima vitima foi removida. A pagina que
 * entra a seguir ocupa esse lugar e o ponteiro avanca para a frame seguinte
 * (relogio classico: a nova pagina fica no sitio da vitima). -1 = sem buraco. */
static int clock_hole = -1;

int set_eviction_algo(const char *ev_str) {
    if (ev_str == NULL) return -1;
    for (int i = 0; eviction_algo_str[i] != NULL; i++) {
        if (strcasecmp(eviction_algo_str[i], ev_str) == 0) {
            eviction_algo = (eviction_algo_en) i;
            return eviction_algo;
        }
    }
    return -1;
}

void set_random_seed(unsigned seed) {
    srand(seed);          // chamado antes de lancar as threads; rand() so e usado com a frame_table segura
}

const char *get_eviction_algo_str(void) {
    return eviction_algo_str[eviction_algo];
}

/* ------------------------------------------------------------------ */
/* Criação de estruturas                                              */
/* ------------------------------------------------------------------ */

frame_table_t *create_frame_table(int num_pframes) {
    if (num_pframes <= 0) {
        printf("create_frame_table: invalid num_pframes=%d\n", num_pframes);
        return NULL;
    }

    frame_table_t *ft = malloc(sizeof(frame_table_t));
    if (!ft) {
        printf("Cannot allocate memory for frame table\n");
        return NULL;
    }

    ft->frames = calloc((size_t)num_pframes, sizeof(frame_desc_t));
    if (!ft->frames) {
        printf("Cannot allocate memory for frame descriptors\n");
        free(ft);
        return NULL;
    }
    ft->num_pframes = num_pframes;
    simlock_init(&ft->lock, "frame_table", RANK_FRAMES);
    for (int i = 0; i < num_pframes; ++i) ft->frames[i].pid = -1;

    if (init_free_stack(&ft->free_stack, num_pframes) < 0) {
        free(ft->frames);
        free(ft);
        return NULL;
    }
    if (init_eviction_arr(&ft->eviction_order, num_pframes) < 0) {
        printf("Cannot allocate memory for eviction order\n");
        free(ft->free_stack.ids);
        free(ft->frames);
        free(ft);
        return NULL;
    }
    return ft;
}

void destroy_frame_table(frame_table_t *ft) {
    if (!ft) return;
    free(ft->eviction_order.ids);
    free(ft->free_stack.ids);
    free(ft->frames);
    free(ft);
}

void swap_init(swap_hash_t *swap) {
    simlock_init(&swap->lock, "swap", RANK_SWAP);
}

int create_page_table(page_table_t *pt, int num_vpages) {
    if (pt == NULL || num_vpages <= 0) {
        printf("Invalid page table\n");
        return -1;
    }
    pt->ptes = malloc((size_t)num_vpages * sizeof(pte_t));
    if (pt->ptes == NULL) {
        printf("Cannot allocate memory for page table\n");
        return -1;
    }
    pt->nvalid = num_vpages;
    simlock_init(&pt->lock, "pt", RANK_PT);
    for (int i = 0; i < num_vpages; ++i) {
        pt->ptes[i].pfn = INVALID_PFN;
        pt->ptes[i].present = 0;
        pt->ptes[i].referenced = 0;
        pt->ptes[i].dirty = 0;
        pt->ptes[i].last_accessed = 0;
    }
    return 0;
}

int is_active(pte_t *page) {
    return page != NULL && page->present;
}

int is_valid(pte_t *page) {
    return page != NULL && page->pfn != INVALID_PFN;
}

pte_t *find_page(page_table_t *pt, int32_t vpn) {
    if (pt == NULL || vpn < 0 || (uint32_t)vpn >= pt->nvalid) {
        return NULL;
    }
    return &pt->ptes[vpn];
}

/* ------------------------------------------------------------------ */
/* Pilha de frames livres                                            */
/* ------------------------------------------------------------------ */

int init_free_stack(free_stack_t *stack, int num_pframes) {
    if (stack == NULL || num_pframes <= 0) {
        printf("Invalid free stack\n");
        return -1;
    }
    stack->ids = malloc((size_t)num_pframes * sizeof(uint32_t));
    if (stack->ids == NULL) {
        printf("Cannot allocate memory for free stack\n");
        return -1;
    }
    stack->top = num_pframes - 1;
    stack->max_size = num_pframes;
    for (int i = 0; i < num_pframes; ++i) stack->ids[i] = i;
    return 0;
}

int push_free_frame(free_stack_t *stack, int pfn) {
    if (stack == NULL || pfn < 0 || stack->top >= (stack->max_size - 1)) {
        return 0;
    }
    stack->ids[++(stack->top)] = (uint32_t)pfn;
    return 1;
}

// FIFO na prática: devolve o elemento mais antigo (fundo) e faz shift.
int pop_free_frame(free_stack_t *stack) {
    if (stack == NULL || stack->top < 0) return INVALID_PFN;
    int pfn = stack->ids[0];
    for (int i = 1; i <= stack->top; ++i) stack->ids[i - 1] = stack->ids[i];
    stack->top--;
    return pfn;
}

/* ------------------------------------------------------------------ */
/* Swap (backing store)                                              */
/* ------------------------------------------------------------------ */

int swap_out(swap_hash_t *swap, frame_desc_t *fd) {
    pte_t *pte = fd->pte;
    uint64_t page_key = (((uint64_t)fd->pid) << 32) | ((uint64_t)fd->vpn);

    simlock_lock(&swap->lock);          // rank 30: ultimo da hierarquia
    // B4: se a página já lá está (foi swap-in sem apagar), atualiza no lugar.
    swapped_page_t *existing = NULL;
    HASH_FIND(hh, swap->pages, &page_key, sizeof(uint64_t), existing);
    if (existing) {
        existing->dirty = pte->dirty;
        existing->last_accessed = pte->last_accessed;
        int n = ++nswapout;
        printf("[SWAP-OUT] pid=%d vpn=%d (pfn=%d) escrita em swap (ja existia, atualizada) | total swap-out=%d\n",
               fd->pid, fd->vpn, pte->pfn, n);
        simlock_unlock(&swap->lock);
        return 0;
    }

    swapped_page_t *swapped_page = malloc(sizeof(swapped_page_t));
    if (!swapped_page) {
        printf("Cannot allocate memory for swapped page\n");
        simlock_unlock(&swap->lock);
        return -1;
    }
    swapped_page->page_id = page_key;
    swapped_page->dirty = pte->dirty;
    swapped_page->last_accessed = pte->last_accessed;
    HASH_ADD(hh, swap->pages, page_id, sizeof(uint64_t), swapped_page);
    swap->num_swapped += 1;
    int n = ++nswapout;
    printf("[SWAP-OUT] pid=%d vpn=%d (pfn=%d) escrita em swap (nova) | total swap-out=%d\n",
           fd->pid, fd->vpn, pte->pfn, n);
    simlock_unlock(&swap->lock);
    return 0;
}

void destroy_swap(swap_hash_t *swap) {
    if (swap == NULL) return;
    swapped_page_t *swapped_page, *tmp;
    HASH_ITER(hh, swap->pages, swapped_page, tmp) {
        HASH_DEL(swap->pages, swapped_page);
        free(swapped_page);
    }
    swap->num_swapped = 0;
}

int swap_in(swap_hash_t *swap, frame_desc_t *fd) {
    pte_t *pte = fd->pte;
    uint64_t page_key = (((uint64_t)fd->pid) << 32) | ((uint64_t)fd->vpn);
    swapped_page_t *swapped_page = NULL;
    simlock_lock(&swap->lock);
    HASH_FIND(hh, swap->pages, &page_key, sizeof(uint64_t), swapped_page);
    if (!swapped_page) {
        printf("vpn %d of process %d not found in swap\n", fd->vpn, fd->pid);
        simlock_unlock(&swap->lock);
        return -1;
    }
    // A cópia em swap mantém-se: a página volta limpa e, se não for escrita,
    // não precisa de ser escrita outra vez na próxima evicção.
    pte->dirty = 0;
    atomic_store(&fd->dirty_hint, 0);
    pte->last_accessed = swapped_page->last_accessed;
    int n = ++nswapin;
    printf("[SWAP-IN]  pid=%d vpn=%d lida do swap para pfn=%d | total swap-in=%d\n",
           fd->pid, fd->vpn, fd->pte->pfn, n);
    simlock_unlock(&swap->lock);
    return 0;
}

/* ------------------------------------------------------------------ */
/* Acesso a paginas, falta e evicção                                  */
/* ------------------------------------------------------------------ */

/* Falta de pagina. Chamar com o lock da frame_table seguro (e SEM nenhum pt seguro). */
static void page_fault(pcb_t *pcb, frame_table_t *ft, swap_hash_t *swap, int vpn, int is_write) {
    uint32_t ts = ++access_sequence;
    int acc = ++npageacc;
    int nf = ++npagefaults;
    page_table_t *pt = &pcb->page_table;

    simlock_lock(&pt->lock);                            // 20 -> 21
    pte_t *pte = find_page(pt, vpn);
    if (pte == NULL) {
        printf("ERROR: invalid vpn %d for process %d\n", vpn, pcb->pid);
        simlock_unlock(&pt->lock);
        return;
    }
    int in_swap = is_valid(pte);
    printf("#%02d [FAULT] pid=%d vpn=%d (%s)%s | total faults=%d\n", acc, pcb->pid, vpn,
           in_swap ? "estava em swap" : "primeiro acesso",
           eviction_algo == NRU ? " | RM=10" : "", nf);

    int32_t pfn = pop_free_frame(&ft->free_stack);
    if (pfn == INVALID_PFN) {          // B2
        printf("ERROR: no free pframe for vpn %d of process %d\n", vpn, pcb->pid);
        simlock_unlock(&pt->lock);
        return;
    }
    frame_desc_t *fd = &ft->frames[pfn];
    fd->pte = pte;
    fd->pid = pcb->pid;
    fd->vpn = vpn;
    fd->pt_lock = &pt->lock;
    pte->pfn = pfn;
    if (in_swap) {
        if (swap_in(swap, fd) < 0)                      // 20 -> 21 -> 30
            printf("WARNING: swap-in failed for vpn %d of process %d\n", vpn, pcb->pid);
    } else {
        pte->dirty = 0;               // uma pagina recem-alocada comeca limpa
        atomic_store(&fd->dirty_hint, 0);
    }
    pte->present = 1;
    pte->referenced = 1;
    pte->last_accessed = ts;
    atomic_store(&fd->last_access, ts);
    atomic_store(&fd->ref, 1);
    if (is_write) {
        pte->dirty = 1;
        atomic_store(&fd->dirty_hint, 1);
        printf("[DIRTY]    pid=%d vpn=%d pfn=%d (escrita)\n", pcb->pid, vpn, pte->pfn);
    }
    simlock_unlock(&pt->lock);

    update_eviction_array(&ft->eviction_order, pfn, ts);   // estrutura unica, sob o lock da frame_table
}

static int swap_contains_page(swap_hash_t *swap, int32_t pid, int32_t vpn) {
    if (swap == NULL) return 0;
    uint64_t page_key = (((uint64_t)pid) << 32) | (uint32_t)vpn;
    swapped_page_t *page = NULL;
    simlock_lock(&swap->lock);
    HASH_FIND(hh, swap->pages, &page_key, sizeof(page_key), page);
    simlock_unlock(&swap->lock);
    return page != NULL;
}

/* Chamar com o lock da frame_table seguro. A vitima pode ser de OUTRO processo:
 * adquire-se o lock da tabela de paginas dela (21), de cada vez um so. */
int page_eviction(frame_table_t *frame_table, swap_hash_t *swap, int32_t min_pages_threshold) {
    evict_ft = frame_table;   // para os algoritmos consultarem R / M / last_access
    while (frame_table->free_stack.top + 1 < min_pages_threshold) {
        int evict_pfn = evict(&frame_table->eviction_order);
        if (evict_pfn == INVALID_PFN) {
            printf("No pframe to evict!\n");
            return -1;
        }
        frame_desc_t *fd = &frame_table->frames[evict_pfn];
        pte_t *pte = fd->pte;
        if (!pte) {
            printf("pfn %d has no valid vpn to evict!\n", evict_pfn);
            continue;
        }
        simlock_t *victim_lock = fd->pt_lock;
        simlock_lock(victim_lock);                       // 20 -> 21 (pt da vitima)
        pte->present = 0;
        printf("[EVICT]    algoritmo=%s vitima: pid=%d vpn=%d pfn=%d (%s)\n",
               get_eviction_algo_str(), fd->pid, fd->vpn, evict_pfn,
               pte->dirty ? "dirty -> swap-out" : "limpa -> descartada");
        if (pte->dirty) {
            if (swap_out(swap, fd) < 0) {                // 20 -> 21 -> 30
                printf("Failed to swap out vpn %d of process %d\n", fd->vpn, fd->pid);
            }
        } else if (!swap_contains_page(swap, fd->pid, (int32_t)fd->vpn)) {
            /* Página limpa sem cópia em swap pode ser recriada; não deixar
             * um PFN antigo fazer a falta seguinte acreditar que está em swap. */
            pte->pfn = INVALID_PFN;
        }
        pte->referenced = 0;
        simlock_unlock(victim_lock);
        /* A frame deixa de pertencer a este processo. */
        fd->pid = -1;
        fd->pte = NULL;
        fd->vpn = 0;
        fd->pt_lock = NULL;
        atomic_store(&fd->dirty_hint, 0);
        atomic_store(&fd->ref, 0);
        push_free_frame(&frame_table->free_stack, evict_pfn);
    }
    return 0;
}

void vm_access(pcb_t *pcb, frame_table_t *ft, swap_hash_t *swap, int vpn, int is_write, int threshold) {
    page_table_t *pt = &pcb->page_table;

    /* 1. Caminho rapido: HIT. So o lock da tabela de paginas do proprio processo. */
    simlock_lock(&pt->lock);
    pte_t *pte = find_page(pt, vpn);
    if (pte == NULL) {
        printf("ERROR: invalid vpn %d for process %d\n", vpn, pcb->pid);
        simlock_unlock(&pt->lock);
        return;
    }
    if (is_active(pte)) {
        uint32_t ts = ++access_sequence;
        int acc = ++npageacc;
        frame_desc_t *fd = &ft->frames[pte->pfn];
        int was_dirty = pte->dirty;
        pte->last_accessed = ts;
        pte->referenced = 1;
        atomic_store(&fd->last_access, ts);
        atomic_store(&fd->ref, 1);
        if (eviction_algo == NRU)
            printf("#%02d [HIT]   pid=%d vpn=%d pfn=%d | RM=1%d\n", acc, pcb->pid, vpn, pte->pfn, was_dirty ? 1 : 0);
        else
            printf("#%02d [HIT]   pid=%d vpn=%d pfn=%d\n", acc, pcb->pid, vpn, pte->pfn);
        if (eviction_algo == CLOCK)
            printf("[CLOCK] hit: vpn=%d fica com R=1\n", vpn);
        if (is_write) {
            pte->dirty = 1;
            atomic_store(&fd->dirty_hint, 1);
            printf("[DIRTY]    pid=%d vpn=%d pfn=%d (escrita)\n", pcb->pid, vpn, pte->pfn);
        }
        simlock_unlock(&pt->lock);
        return;
    }
    simlock_unlock(&pt->lock);      // largar o pt ANTES de pedir a frame_table (ordem 20 -> 21)

    /* 2. Falta de pagina: frame_table -> (evicao: pt da vitima -> swap) -> pt proprio. */
    simlock_lock(&ft->lock);
    page_eviction(ft, swap, threshold);
    page_fault(pcb, ft, swap, vpn, is_write);
    simlock_unlock(&ft->lock);
}

/* ------------------------------------------------------------------ */
/* Tabelas de estado (VIRTUAL | RAM | SWAP) apos cada acesso          */
/* ------------------------------------------------------------------ */

#define TBL_W   19
#define TBL_GAP "    "

typedef struct {
    const char *title;
    const char *h1;
    const char *h2;
    int n;
    char (*k)[16];
    char (*v)[16];
} tbl_t;

static int tbl_lines(const tbl_t *t) {
    return 4 + (t->n > 0 ? t->n : 1) + 1;
}

/* Linha L (0 = titulo, 1 = separador, 2 = cabecalho, 3 = separador, 4.. = dados). */
static void tbl_line(const tbl_t *t, int L, char *out, size_t size) {
    if (L == 0) {
        snprintf(out, size, "%-*.*s", TBL_W, TBL_W, t->title);
    } else if (L == 1 || L == 3 || L == tbl_lines(t) - 1) {
        snprintf(out, size, "+------+----------+");
    } else if (L == 2) {
        snprintf(out, size, "| %-4s | %-8s |", t->h1, t->h2);
    } else if (t->n <= 0) {
        snprintf(out, size, "| %-4s | %-8s |", "", "(vazio)");
    } else {
        snprintf(out, size, "| %-4s | %-8s |", t->k[L - 4], t->v[L - 4]);
    }
}

/* Mostra as 3 tabelas lado a lado: VIRTUAL (tabela de paginas do processo),
 * RAM (frames) e SWAP. Chamar depois de cada acesso a uma pagina. */
void print_memory_state(pcb_t *pcb, frame_table_t *frame_table, swap_hash_t *swap) {
    static int legend_done = 0;
    if (!legend_done) {
        printf("[ESTADO] legenda: VIRTUAL vpn -> frame (S=so em swap, -=nunca acedida, *=dirty) | "
               "RAM pfn -> pid:vpn (*=dirty) | SWAP pid:vpn\n");
        legend_done = 1;
    }
    printf("[ESTADO] ---- apos o acesso #%02d (pid=%d) ----\n", npageacc, (int)pcb->pid);

    /* VIRTUAL. Com muitas paginas (>32) so mostra as ja usadas. */
    int nv = (int)pcb->page_table.nvalid;
    int shown[nv > 0 ? nv : 1];
    int ns = 0;
    for (int i = 0; i < nv; ++i) {
        pte_t *p = &pcb->page_table.ptes[i];
        if (nv <= 32 || p->present || is_valid(p)) shown[ns++] = i;
    }
    char vk[ns > 0 ? ns : 1][16], vv[ns > 0 ? ns : 1][16];
    for (int k = 0; k < ns; ++k) {
        pte_t *p = &pcb->page_table.ptes[shown[k]];
        snprintf(vk[k], 16, "%d", shown[k]);
        if (p->present)       snprintf(vv[k], 16, "%d%s", (int)p->pfn, p->dirty ? "*" : "");
        else if (is_valid(p)) snprintf(vv[k], 16, "S");
        else                  snprintf(vv[k], 16, "-");
    }

    /* RAM */
    int nf = frame_table->num_pframes;
    char rk[nf > 0 ? nf : 1][16], rv[nf > 0 ? nf : 1][16];
    for (int i = 0; i < nf; ++i) {
        frame_desc_t *fd = &frame_table->frames[i];
        snprintf(rk[i], 16, "%d", i);
        if (fd->pte != NULL)
            snprintf(rv[i], 16, "%d:%d%s", (int)fd->pid, (int)fd->vpn, fd->pte->dirty ? "*" : "");
        else
            snprintf(rv[i], 16, "livre");
    }

    /* SWAP */
    int nsw = (int)HASH_COUNT(swap->pages);
    char sk[nsw > 0 ? nsw : 1][16], sv[nsw > 0 ? nsw : 1][16];
    int ks = 0;
    swapped_page_t *sp, *tmp;
    HASH_ITER(hh, swap->pages, sp, tmp) {
        if (ks >= nsw) break;
        snprintf(sk[ks], 16, "%d", ks);
        snprintf(sv[ks], 16, "%d:%d", (int)(sp->page_id >> 32), (int)(sp->page_id & 0xffffffffu));
        ks++;
    }

    char vtitle[32];
    snprintf(vtitle, sizeof vtitle, "VIRTUAL pid=%d", (int)pcb->pid);
    tbl_t t[3] = {
        { vtitle, "vpn", "frame",   ns, vk, vv },
        { "RAM",  "pfn", "pid:vpn", nf, rk, rv },
        { "SWAP", "#",   "pid:vpn", ks, sk, sv },
    };

    int maxl = 0;
    for (int i = 0; i < 3; ++i)
        if (tbl_lines(&t[i]) > maxl) maxl = tbl_lines(&t[i]);

    for (int L = 0; L < maxl; ++L) {
        printf("[ESTADO]   ");
        for (int i = 0; i < 3; ++i) {
            char buf[64];
            if (L < tbl_lines(&t[i])) tbl_line(&t[i], L, buf, sizeof buf);
            else                      snprintf(buf, sizeof buf, "%*s", TBL_W, "");
            printf("%s%s", buf, i < 2 ? TBL_GAP : "");
        }
        printf("\n");
    }
}

/* ------------------------------------------------------------------ */
/* Libertação de páginas quando o processo termina                   */
/* ------------------------------------------------------------------ */

int free_frames_from_memory(frame_table_t *frame_table, int32_t pid) {
    int count = 0;
    for (int i = 0; i < frame_table->num_pframes; i++) {
        frame_desc_t *fd = &frame_table->frames[i];
        if (fd->pid == pid) {
            push_free_frame(&frame_table->free_stack, i);
            remove_from_eviction_array(&frame_table->eviction_order, i);   // B3
            if (fd->pte) fd->pte->pfn = INVALID_PFN;    // pt do processo seguro por free_pages()
            fd->pte = NULL;
            fd->pid = -1;
            fd->vpn = 0;
            fd->pt_lock = NULL;
            atomic_store(&fd->dirty_hint, 0);
            atomic_store(&fd->ref, 0);
            count++;
        }
    }
    return count;
}

int swap_del(swap_hash_t *swap, int32_t pid, int32_t vpn) {
    uint64_t page_key = (((uint64_t)pid) << 32) | ((uint64_t)vpn);
    swapped_page_t *swapped_page = NULL;
    simlock_lock(&swap->lock);
    HASH_FIND(hh, swap->pages, &page_key, sizeof(uint64_t), swapped_page);
    if (!swapped_page) { simlock_unlock(&swap->lock); return 0; }
    HASH_DEL(swap->pages, swapped_page);
    free(swapped_page);
    swap->num_swapped -= 1;
    simlock_unlock(&swap->lock);
    return 1;
}

int free_frames_from_swap(swap_hash_t *swap, int32_t pid, int32_t pages) {
    int count = 0;
    for (int i = 0; i < pages; i++) {
        count += swap_del(swap, pid, i);
    }
    return count;
}

void free_pages(frame_table_t *frame_table, swap_hash_t *swap, pcb_t *pcb) {
    simlock_lock(&frame_table->lock);             // 20
    evict_ft = frame_table;
    simlock_lock(&pcb->page_table.lock);          // 21 (processo parado: ninguem o usa, mas as frames dele sim)
    int mem = free_frames_from_memory(frame_table, pcb->pid);
    int sw  = free_frames_from_swap(swap, pcb->pid, pcb->page_table.nvalid);   // 30, de cada vez
    for (uint32_t i = 0; i < pcb->page_table.nvalid; i++) {
        pcb->page_table.ptes[i].pfn = INVALID_PFN;
        pcb->page_table.ptes[i].present = 0;
    }
    /* As duas linhas seguintes vao no mesmo printf para ficarem juntas no log. */
    printf("Process %d terminated: freed %d pframes from RAM, %d vpages from swap\n"
           "%s stats: accesses=%d faults=%d swap-in=%d swap-out=%d fault-rate=%.3f\n",
           pcb->pid, mem, sw,
           get_eviction_algo_str(), (int)npageacc, (int)npagefaults, (int)nswapin, (int)nswapout,
           npageacc ? (float)npagefaults / (float)npageacc : 0.0f);
    simlock_unlock(&pcb->page_table.lock);
    simlock_unlock(&frame_table->lock);
}

/* Totais finais (chamado pela main depois de todas as threads terminarem). */
void vm_print_summary(void) {
    printf("[RESUMO] VM %s: acessos=%d faltas=%d swap-in=%d swap-out=%d taxa-de-faltas=%.3f\n",
           get_eviction_algo_str(), (int)npageacc, (int)npagefaults, (int)nswapin, (int)nswapout,
           npageacc ? (float)npagefaults / (float)npageacc : 0.0f);
}

/* ------------------------------------------------------------------ */
/* Estrutura de ordem de evicção                                     */
/* ------------------------------------------------------------------ */

int init_eviction_arr(array_t *array, int num_pframes) {
    if (array == NULL || num_pframes <= 0) return -1;
    array->ids = malloc((size_t)num_pframes * sizeof(array_elem_t));
    if (array->ids == NULL) {
        printf("Cannot allocate memory for eviction array\n");
        return -1;
    }
    array->top = -1;
    array->max_size = num_pframes;
    array->last_index = 0;
    srand((unsigned)time(NULL));   // usado pelo RANDOM
    return 0;
}

/**
 * FIFO: devolve a frame que está há mais tempo carregada (a da frente) e faz shift.
 */
int32_t fifo_eviction(array_t *fifo) {
    if (fifo == NULL || fifo->top < 0) return INVALID_PFN;
    int32_t pfn = fifo->ids[0].pfn;
    for (int i = 1; i <= fifo->top; ++i) {
        fifo->ids[i - 1] = fifo->ids[i];
    }
    fifo->top--;
    return pfn;
}

/**
 * Regista um acesso a `pfn` na estrutura de ordem de evicção.
 * Se a frame ainda não estiver registada, é acrescentada no fim (ordem FIFO).
 */
int update_eviction_array(array_t *eviction_arr, int pfn, uint32_t current_time_ms) {
    if (eviction_arr == NULL || pfn < 0) return 0;
    for (int i = 0; i <= eviction_arr->top; i++)
        if (eviction_arr->ids[i].pfn == (uint32_t)pfn) return 1;      // ja registada (R e last_access vivem na frame)
    if (eviction_arr->top >= (eviction_arr->max_size - 1)) return 0;

    /* Nova frame. Por omissao entra no fim da lista (ordem FIFO). No CLOCK,
     * se acabou de haver uma evicao, ocupa o lugar da vitima. */
    int slot = eviction_arr->top + 1;
    if (eviction_algo == CLOCK && clock_hole >= 0 && clock_hole <= slot) slot = clock_hole;
    for (int i = eviction_arr->top + 1; i > slot; --i)
        eviction_arr->ids[i] = eviction_arr->ids[i - 1];
    eviction_arr->top++;
    eviction_arr->ids[slot].pfn = pfn;
    if (eviction_algo == CLOCK) {
        if (clock_hole >= 0) {
            eviction_arr->last_index = (slot + 1) % (eviction_arr->top + 1);   // ponteiro avanca
            clock_hole = -1;
        }
        char titulo[96];
        snprintf(titulo, sizeof titulo, "vpn=%d entra no slot %d (R=1); ponteiro no slot %d",
                 frame_vpn((uint32_t)pfn), slot, (int)eviction_arr->last_index);
        print_clock(eviction_arr, (int)eviction_arr->last_index, -1, slot, titulo);
    }
    (void)current_time_ms;
    return 1;
}

/**
 * B3: retira `pfn` da estrutura de ordem de evicção (quando a frame é
 * libertada porque o processo terminou).
 */
void remove_from_eviction_array(array_t *eviction_arr, int pfn) {
    if (eviction_arr == NULL) return;
    clock_hole = -1;
    for (int i = 0; i <= eviction_arr->top; i++) {
        if (eviction_arr->ids[i].pfn == (uint32_t)pfn) {
            for (int j = i + 1; j <= eviction_arr->top; j++) {
                eviction_arr->ids[j - 1] = eviction_arr->ids[j];
            }
            eviction_arr->top--;
            if (eviction_arr->top < 0) {
                eviction_arr->last_index = 0;
            } else {
                if (i < eviction_arr->last_index) eviction_arr->last_index--;
                if (eviction_arr->last_index < 0 || eviction_arr->last_index > eviction_arr->top)
                    eviction_arr->last_index = 0;
            }
            return;
        }
    }
}

/* Remove um elemento da ordem de eviccao, preservando o ponteiro CLOCK. */
static int32_t remove_eviction_index(array_t *array, int index) {
    if (array == NULL || index < 0 || index > array->top) return INVALID_PFN;
    int32_t pfn = (int32_t)array->ids[index].pfn;
    for (int i = index + 1; i <= array->top; ++i)
        array->ids[i - 1] = array->ids[i];
    array->top--;
    if (array->top < 0) array->last_index = 0;
    else {
        if (index > array->top) index = 0;
        array->last_index = index;
    }
    return pfn;
}

static int32_t random_eviction(array_t *array) {
    if (array == NULL || array->top < 0) return INVALID_PFN;
    int index = rand() % (array->top + 1);
    printf("[VM-RANDOM] escolheu índice=%d pfn=%u\n", index, array->ids[index].pfn);
    return remove_eviction_index(array, index);
}

static int32_t lru_eviction(array_t *array) {
    if (array == NULL || array->top < 0) return INVALID_PFN;
    int oldest = 0;
    for (int i = 1; i <= array->top; ++i)
        if (fr_last(array->ids[i].pfn) < fr_last(array->ids[oldest].pfn)) oldest = i;
    printf("[VM-LRU] escolheu índice=%d pfn=%u last_accessed=%u\n",
           oldest, array->ids[oldest].pfn, fr_last(array->ids[oldest].pfn));
    return remove_eviction_index(array, oldest);
}

/* Bit M (modified/dirty) da página que ocupa a frame `pfn`. */
static int frame_modified(uint32_t pfn) {
    if (evict_ft == NULL || pfn >= (uint32_t)evict_ft->num_pframes) return 0;
    return atomic_load(&evict_ft->frames[pfn].dirty_hint) ? 1 : 0;
}

static int frame_pid(uint32_t pfn) {
    if (evict_ft == NULL || pfn >= (uint32_t)evict_ft->num_pframes) return -1;
    return (int)evict_ft->frames[pfn].pid;
}

static int frame_vpn(uint32_t pfn) {
    if (evict_ft == NULL || pfn >= (uint32_t)evict_ft->num_pframes) return -1;
    return (int)evict_ft->frames[pfn].vpn;
}

/* NRU clássico: classe = 2*R + M
 *   0 = 00 (não ref., limpa)   1 = 01 (não ref., modificada)
 *   2 = 10 (ref., limpa)       3 = 11 (ref., modificada)
 * Evicta-se uma frame ao acaso da classe mais baixa não vazia.
 * O bit R é limpo nas frames sobreviventes depois de cada decisão. */
static int32_t nru_eviction(array_t *array) {
    if (array == NULL || array->top < 0) return INVALID_PFN;
    static int legend_done = 0;
    int n = array->top + 1;
    int cls[n];
    int best = 3;

    if (!legend_done) {
        printf("[NRU] legenda: pid:vpn=RM  (R=referenciada, M=modificada); "
               "classe=2*R+M; sai a classe mais baixa; R limpo após cada evicção\n");
        legend_done = 1;
    }

    char *line = malloc((size_t)n * 32 + 128);
    size_t len = 0;
    if (line) line[0] = '\0';
    for (int i = 0; i < n; ++i) {
        int R = fr_ref(array->ids[i].pfn) ? 1 : 0;
        int M = frame_modified(array->ids[i].pfn);
        cls[i] = 2 * R + M;
        if (cls[i] < best) best = cls[i];
        if (line)
            len += (size_t)snprintf(line + len, (size_t)n * 32 + 128 - len, " %d:%d=%d%d",
                                    frame_pid(array->ids[i].pfn),
                                    frame_vpn(array->ids[i].pfn), R, M);
    }

    int candidates[n];
    int count = 0;
    for (int i = 0; i < n; ++i)
        if (cls[i] == best) candidates[count++] = i;
    int index = candidates[rand() % count];

    printf("[NRU] frames:%s\n", line ? line : " (sem memoria)");
    printf("[NRU] classe mais baixa=%d (%d%d), %d candidato(s) -> vitima %d:%d\n",
           best, best >> 1, best & 1, count,
           frame_pid(array->ids[index].pfn), frame_vpn(array->ids[index].pfn));
    free(line);

    int32_t pfn = remove_eviction_index(array, index);
    for (int i = 0; i <= array->top; ++i) fr_set_ref(array->ids[i].pfn, 0);
    return pfn;
}

/* ---- Desenho do relogio (bola) --------------------------------------- */
static double clk_sin(double x) {
    const double PI = 3.14159265358979323846;
    while (x > PI)  x -= 2 * PI;
    while (x < -PI) x += 2 * PI;
    double term = x, sum = x;
    for (int k = 1; k < 12; ++k) {
        term *= -x * x / ((2.0 * k) * (2.0 * k + 1));
        sum += term;
    }
    return sum;
}
static double clk_cos(double x) { return clk_sin(x + 1.57079632679489661923); }
static int clk_round(double v) { return (int)(v < 0 ? v - 0.5 : v + 0.5); }

#define CLK_MAX_DRAW 24

/* Desenha o relogio com um slot por frame fisica (idx 0 no topo, sentido
 * horario). Os slots ainda sem pagina aparecem vazios ("--"), por isso o
 * relogio comeca vazio e vai-se compondo a medida que as paginas entram.
 * O centro 'O' liga por uma linha de '*' ao slot apontado, que aparece entre [ ].
 * Cada slot mostra vpn(R).
 *   hand  : indice do ponteiro na lista (compactada)
 *   hole  : slot que ficou vazio por causa de uma vitima (-1 = nenhum)
 *   mark  : slot a destacar com '+' (pagina que acabou de entrar; -1 = nenhum) */
static int clk_slot_to_index(const array_t *a, int s, int hole) {
    int idx = s;
    if (hole >= 0) {
        if (s == hole) return -1;
        if (s > hole) idx = s - 1;
    }
    return (idx >= 0 && idx <= a->top) ? idx : -1;
}

static void print_clock(const array_t *a, int hand, int hole, int mark, const char *titulo) {
    const double PI = 3.14159265358979323846;
    int n = a->max_size;                       // um slot por frame fisica
    printf("[CLOCK] %s\n", titulo);
    if (n <= 0) return;
    int hand_slot = hand;
    if (a->top < 0) hand_slot = 0;
    else if (hole >= 0 && hand >= hole) hand_slot = hand + 1;
    if (hand_slot < 0 || hand_slot >= n) hand_slot = 0;

    if (n > CLK_MAX_DRAW) {            // demasiadas frames para desenhar: lista simples
        for (int s = 0; s < n; ++s) {
            int idx = clk_slot_to_index(a, s, hole);
            if (idx < 0) printf("[CLOCK]   slot=%d --%s\n", s, s == hand_slot ? "  <-- ponteiro" : "");
            else printf("[CLOCK]   slot=%d vpn=%d R=%d%s\n", s, frame_vpn(a->ids[idx].pfn),
                        fr_ref(a->ids[idx].pfn) ? 1 : 0, s == hand_slot ? "  <-- ponteiro" : "");
        }
        return;
    }

    int ry = n / 2 + 2;
    int rx = 2 * ry + 6;              // os carateres sao ~2x mais altos que largos
    int H = 2 * ry + 1, W = 2 * rx + 14;
    int cx = W / 2, cy = ry;
    char grid[H][W + 1];
    for (int y = 0; y < H; ++y) {
        memset(grid[y], ' ', (size_t)W);
        grid[y][W] = '\0';
    }

    for (int k = 0; k < 96; ++k) {     // circunferencia
        double ang = 2 * PI * k / 96;
        int x = cx + clk_round(rx * clk_cos(ang));
        int y = cy + clk_round(ry * clk_sin(ang));
        if (x >= 0 && x < W && y >= 0 && y < H) grid[y][x] = '.';
    }

    int px[n], py[n];
    for (int i = 0; i < n; ++i) {
        double ang = 2 * PI * i / n - PI / 2;
        px[i] = cx + clk_round(rx * clk_cos(ang));
        py[i] = cy + clk_round(ry * clk_sin(ang));
    }

    int dx = px[hand_slot] - cx, dy = py[hand_slot] - cy;   // ponteiro: do centro ate ao slot
    int adx = dx < 0 ? -dx : dx, ady = dy < 0 ? -dy : dy;
    int steps = adx > ady ? adx : ady;
    for (int s = 1; s < steps; ++s) {
        int x = cx + clk_round((double)dx * s / steps);
        int y = cy + clk_round((double)dy * s / steps);
        if (x >= 0 && x < W && y >= 0 && y < H) grid[y][x] = '*';
    }
    grid[cy][cx] = 'O';

    for (int i = 0; i < n; ++i) {      // slots
        char lab[32];
        int idx = clk_slot_to_index(a, i, hole);
        int len;
        if (idx < 0) {
            len = snprintf(lab, sizeof lab, i == hand_slot ? "[--]" : " -- ");
        } else {
            int vpn = frame_vpn(a->ids[idx].pfn), r = fr_ref(a->ids[idx].pfn) ? 1 : 0;
            if (i == hand_slot)      len = snprintf(lab, sizeof lab, "[%d(%d)]", vpn, r);
            else if (i == mark)      len = snprintf(lab, sizeof lab, "+%d(%d)+", vpn, r);
            else                     len = snprintf(lab, sizeof lab, " %d(%d) ", vpn, r);
        }
        int x0 = px[i] - len / 2;
        for (int k = 0; k < len; ++k) {
            int x = x0 + k;
            if (x >= 0 && x < W && py[i] >= 0 && py[i] < H) grid[py[i]][x] = lab[k];
        }
    }

    for (int y = 0; y < H; ++y) {
        int end = W;
        while (end > 0 && grid[y][end - 1] == ' ') --end;
        grid[y][end] = '\0';
        printf("[CLOCK]   %s\n", grid[y]);
    }
    printf("[CLOCK]   vpn(R) | O=centro | *=ponteiro | [..]=slot apontado (slot %d) | +..+=acabou de entrar | --=vazio (slot 0 no topo, sentido horario)\n",
           hand_slot);
}

/* CLOCK: bit=1 dá segunda oportunidade (R passa a 0 e o ponteiro avança);
 * bit=0 identifica a vítima. A pesquisa seguinte começa onde esta terminou.
 * Em cada passo desenha-se o relógio com o ponteiro a apontar para a frame
 * que está a ser analisada. */
static int32_t clock_eviction(array_t *array) {
    if (array == NULL || array->top < 0) return INVALID_PFN;
    int count = array->top + 1;
    if (array->last_index < 0 || array->last_index >= count) array->last_index = 0;
    for (int scanned = 0; scanned < 2 * count + 1; ++scanned) {
        int index = array->last_index;
        int vpn = frame_vpn(array->ids[index].pfn);
        char titulo[96];
        snprintf(titulo, sizeof titulo, "passo %d: ponteiro em idx=%d (vpn=%d, R=%d)",
                 scanned + 1, index, vpn, fr_ref(array->ids[index].pfn) ? 1 : 0);
        print_clock(array, index, -1, -1, titulo);
        if (fr_ref(array->ids[index].pfn) == 0) {
            printf("[CLOCK] R=0 -> VITIMA: vpn=%d (idx=%d)\n", vpn, index);
            int32_t pfn = remove_eviction_index(array, index);
            clock_hole = index;     // a pagina que entra a seguir ocupa este slot
            printf("[CLOCK] vitima removida; o slot %d fica vazio e o ponteiro avanca para a frame seguinte\n", index);
            print_clock(array, array->last_index, clock_hole, -1, "relogio depois de remover a vitima:");
            return pfn;
        }
        int next = (index + 1) % count;
        printf("[CLOCK] R=1 -> R=0 (2a oportunidade); ponteiro %d -> %d%s\n",
               index, next, next <= index ? " (volta ao inicio)" : "");
        fr_set_ref(array->ids[index].pfn, 0);
        array->last_index = next;
    }
    return remove_eviction_index(array, array->last_index);
}

int evict(array_t *eviction_arr) {
    switch (eviction_algo) {
        case FIFO:   return fifo_eviction(eviction_arr);
        case RANDOM: return random_eviction(eviction_arr);
        case LRU:    return lru_eviction(eviction_arr);
        case NRU:    return nru_eviction(eviction_arr);
        case CLOCK:  return clock_eviction(eviction_arr);
        default:
            printf("Eviction algorithm inválido\n");
            return INVALID_PFN;
    }
}

/* ========================================================================== */
/*  O QUE FAZ CADA ALGORITMO DE SUBSTITUICAO DE PAGINAS                       */
/* ========================================================================== */
/*
 * Quando decide? Antes de servir uma falta de pagina (page_eviction), enquanto
 * o numero de frames livres for menor que --threshold, escolhe uma vitima:
 *   - vitima suja (dirty)  -> swap_out (escrita em disco);
 *   - vitima limpa         -> descartada (sem escrita). Se nunca foi para swap,
 *                             volta como "primeiro acesso"; se ja tem copia em
 *                             swap, essa copia mantem-se e volta por swap-in.
 * Os dados de cada frame vivem em frame_table->eviction_order (array_elem_t):
 *   pfn, use_bit (bit R) e last_accessed. O bit M (suja) esta no pte->dirty.
 * Em cada acesso (hit ou falta) update_eviction_array() poe R=1 e atualiza
 * last_accessed (relogio logico access_sequence, cresce a cada acesso).
 *
 * --------------------------------------------------------------------------
 * FIFO (fifo_eviction)  -> cenarios/fifo.csv
 *   - Expulsa a frame que esta ha mais tempo em RAM (a primeira da lista).
 *   - Os hits NAO mudam a ordem: uma pagina muito usada sai na mesma.
 *   - Vantagem: simplicidade, custo O(1), nada para atualizar nos acessos.
 *   - Desvantagem: ignora o uso; sofre da anomalia de Belady (com mais frames
 *     pode haver mais faltas: sequencia 1 2 3 4 1 2 5 1 2 3 4 5 faz 9 faltas
 *     com 3 frames e 10 com 4).
 *
 * RANDOM (random_eviction)  -> cenarios/random.csv
 *   - Escolhe ao acaso uma posicao da lista (rand() % numero_de_frames).
 *   - Vantagem: nao tem um pior caso previsivel e nao guarda informacao.
 *     Num ciclo maior que a memoria (5 paginas em 4 frames) o FIFO, o LRU e o
 *     CLOCK falham sempre; o RANDOM acerta muitas vezes por sorte.
 *   - Desvantagem: pode expulsar a pagina que vai ser pedida a seguir e os
 *     resultados mudam de execucao para execucao (correr varias vezes).
 *
 * LRU (lru_eviction)  -> cenarios/lru.csv
 *   - Expulsa a frame com o last_accessed MAIS ANTIGO (menos recentemente usada).
 *   - Vantagem: aproveita a localidade temporal; paginas "quentes" nunca saem
 *     enquanto houver paginas "frias" mais antigas.
 *   - Desvantagem: guarda um instante por frame e pesquisa todas as frames em
 *     cada evicao; num ciclo maior que a memoria falha sempre.
 *
 * NRU - Not Recently Used (nru_eviction)  -> cenarios/nru.csv
 *   - Classe = 2*R + M:  0 = R0 M0 (nao usada, limpa), 1 = R0 M1 (nao usada,
 *     suja), 2 = R1 M0 (usada, limpa), 3 = R1 M1 (usada, suja).
 *   - Expulsa UMA AO ACASO da classe mais baixa que tenha frames. Se so ha uma
 *     candidata nao ha aleatoriedade. Depois de cada evicao poe R=0 nas
 *     frames que ficam (a nova pagina entra com R=1).
 *   - Vantagem: prefere paginas limpas (so se descartam, sem escrita) e so
 *     precisa de 2 bits; faz menos swap-out do que os outros neste cenario.
 *   - Desvantagem: o R so e limpo quando ha evicao, por isso distingue pouco
 *     o "uso recente" quando ha muitas evicoes seguidas.
 *
 * CLOCK / segunda oportunidade (clock_eviction)  -> cenarios/clock.csv
 *   - As frames formam uma lista circular (slots) com um ponteiro (last_index).
 *     Se a frame apontada tem R=1: poe R=0 e avanca o ponteiro (segunda
 *     oportunidade). Se tem R=0: e a vitima. Se todas tiverem R=1 da uma volta
 *     completa a limpar os bits e sai a primeira (a do ponteiro).
 *   - A nova pagina ocupa o slot da vitima e o ponteiro avanca para o slot
 *     seguinte (clock_hole); a pesquisa seguinte recomeca ai.
 *   - O relogio comeca vazio e o desenho (print_clock) mostra-o a encher a
 *     medida que as paginas entram; "--" = slot vazio, "[..]" = ponteiro,
 *     "+..+" = pagina que acabou de entrar.
 *   - Vantagem: aproxima o LRU com 1 bit por frame, sem timestamps nem
 *     pesquisa por todas as frames; resgata paginas usadas depois de lhes ser
 *     limpo o R.
 *   - Desvantagem: so distingue "usada desde a ultima passagem do ponteiro"
 *     e "nao usada"; com todos os bits a 1 comporta-se como FIFO.
 * --------------------------------------------------------------------------
 * Como ver cada decisao no log: [EVICT] (vitima e se vai para swap), [VM-LRU],
 * [VM-RANDOM], [NRU] (classes de cada frame e vitima) e [CLOCK] (relogio).
 * Contadores finais: linha "<ALGO> stats" (faults, swap-in, swap-out).
 */