# OSSIM — Simulador concorrente (Trabalho Prático 3)

Sistemas Operativos 2026/2027 — Universidade Lusófona.

Extensão do simulador do Trabalho 2 com **vários COREs**, **threads** e **sincronização**.
O formato dos `.csv` está em [`FORMATO_CSV.md`](FORMATO_CSV.md).

## Compilar

```sh
cmake -S . -B build && cmake --build build      # gera build/ossim e build/application
```

## Executar

```sh
./run.sh --cores 2 --sched RR --quantum 200 --vm LRU --vpages 30 --pframes 12 --threshold 1 \
         --scen cenarios/multi/cpu_a.csv --scen cenarios/multi/cpu_b.csv --scen cenarios/multi/cpu_c.csv
```

O `run.sh` arranca o `ossim`, lança uma `application` por `--scen` (em simultâneo), termina o
simulador e deixa três logs na pasta atual: `ossim-*.log`, `basic-*.log` e `threads-*.log`
(lista das threads do `ossim`, obtida com `ps -T`).

## Argumentos do `ossim`

| Argumento | Omissão | Significado |
|---|---|---|
| `--cores N` | `1` | Nº de COREs = nº de threads `core_worker` |
| `--sched ALGO` | `FIFO` | `FIFO`, `RR` ou `MLFQ` |
| `--quantum MS` | RR `500`, MLFQ `100` | RR: time-slice. MLFQ: quantum do nível 0 (níveis 1 e 2: ×2 e ×4) |
| `--vm ALGO` | `FIFO` | `FIFO`, `RANDOM`, `LRU`, `NRU`, `CLOCK` |
| `--vpages N` / `--pframes N` / `--threshold N` | `16` / `10` / `3` | Como no Trabalho 2 |
| `--seed N` | aleatória | Semente do `rand()` (RANDOM e NRU reproduzíveis) |
| `--nolocklog` | desligado | Não imprime as linhas `Lock de ...` (o campo `LOCKS=` de cada linha mantém-se) |

## Threads

| Thread | Quantidade | Função |
|---|---|---|
| `main` | 1 | Cria as outras threads, espera por SIGINT/SIGTERM, faz `join` e imprime o resumo |
| `command_worker` | 1 | `check_new_commands`: aceita ligações, lê RUN/BLOCK, envia ACK e encaminha para a ready/blocked queue |
| `block_worker` | 1 | `check_blocked_queue`: conta o fim dos bloqueios, envia DONE e devolve à command queue |
| `core_worker_0`, `core_worker_1`… | `--cores` | Tira PCBs da ready queue e simula o burst no seu CORE |

## Sincronização: hierarquia de locks

Cada lock tem um *rank*; uma thread só pode pedir um lock de rank **maior** do que o último que
já segura (`simlock_lock` verifica-o em runtime e faz `abort()` se for violado, por isso não há
deadlock por ordem de locks).

| Rank | Lock | Protege | Quando se usa |
|---|---|---|---|
| 10 | `command_queue` | fila de comandos | command_worker, cores e block_worker (inserem) |
| 11 | `blocked_queue` (+ cond `not_empty`) | fila de bloqueados | command_worker e block_worker |
| 12 | `ready_queue` (+ cond `not_empty`) | **uma só** ready_queue (e níveis do MLFQ) para todos os cores | cores e command_worker |
| 20 | `frame_table` | frames, free stack e a **única** estrutura de substituição (relógio/LRU/…) | só numa **falta** de página |
| 21 | `pt_P<pid>` | tabela de páginas de **um** processo | em cada acesso (hit: só este) e na evicção (da vítima) |
| 30 | `swap` | hash da swap | dentro de swap-in/out |

Regras: (1) os três locks de filas nunca se seguram ao mesmo tempo que outro lock; (2) nunca se
segura mais do que um `pt_P<pid>`; (3) um `pt` nunca se segura ao pedir a `frame_table`; (4) o
mutex do `stdout` é uma folha. Os contadores de acessos/faltas/swap são atómicos.

## Cenários

| Ficheiro(s) | Para quê |
|---|---|
| `cenarios/{fifo,random,lru,nru,clock}.csv` | 1 aplicação por algoritmo de substituição (do Trabalho 2) |
| `cenarios/multi/cpu_{a,b,c}.csv` | 3 aplicações CPU-bound: RR/MLFQ a fatiar, vários cores em paralelo |
| `cenarios/multi/io_{a,b}.csv` | Aplicações interativas (CPU curto + bloqueio): `block_worker`, MLFQ |
| `cenarios/multi/mem_{a,b,c}.csv` | Pressão de memória entre processos (use `--pframes 12 --threshold 1`) |

## Scripts

```sh
./correr-t3.sh            # tudo (~3 min): matriz 3 sched x 5 vm, 1/2/3 cores, FIFO vs RR vs MLFQ
./correr-t3.sh matriz     # só a matriz escalonador x substituição de páginas
./correr-t3.sh cores      # só 1, 2 e 3 cores
./correr-t3.sh sched      # só FIFO vs RR vs MLFQ
./correr-t3.sh unico      # as 5 simulações de 1 aplicação do Trabalho 2
./correr-t3.sh locks      # 1 simulação pequena COM as linhas "Lock de ..."
```

Os logs ficam em `logs/t3/` e `logs/t3/resumo.txt` tem uma linha por simulação. A pasta `evidencias/` já traz o resumo e alguns logs de exemplo.

## Como ler o log

Todas as linhas têm o mesmo prefixo:

```
[core_worker_1][t=   106 ms][VM=CLOCK][SCHED=RR][LOCKS=frame_table>pt_P3254][P=3254] #03 [FAULT] pid=3254 vpn=13 ...
```

| Campo | Significado |
|---|---|
| `[core_worker_1]` | thread que escreveu a linha (`core_worker_N`, `command_worker`, `block_worker`, `main`) |
| `t=` | tempo simulado em ms |
| `VM=` | algoritmo de substituição de páginas |
| `SCHED=` | algoritmo de escalonamento de processos |
| `LOCKS=` | locks que a thread segura nesse momento (por ordem de aquisição); `-` = nenhum |
| `P=` | número do processo que a thread está a servir (`-` = nenhum) |

Eventos de locks (a menos que se use `--nolocklog`): `Lock de <nome>: PEDIR / ADQUIRIDO / LIBERTAR`,
`espera na condicao ...` (a thread dorme e liberta o lock) e `condicao ...: SIGNAL / BROADCAST`.
Outros eventos: `RUN`/`BLOCK` (command), `DISPATCH`/`PREEMPT`/`DONE` (cores), `PAGES`,
`[HIT]/[FAULT]/[EVICT]/[SWAP-*]/[CLOCK]/[NRU]/[VM-*]` e `[SHUTDOWN]`.

## Shutdown

`SIGINT`/`SIGTERM` só põem uma flag; a `main` faz `running = 0`, acorda as threads que dormem em
variáveis de condição (`broadcast`), faz `pthread_timedjoin_np` (5 s) a **todas** e confirma em
`/proc/self/task` que só resta a `main` (`[SHUTDOWN] threads vivas depois dos joins: 1`). Por fim
liberta as PCBs que sobraram nas filas (validado com AddressSanitizer/LeakSanitizer).
