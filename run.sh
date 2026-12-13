#!/bin/bash
# Corre o ossim e a(s) application, cada um com o output para um .log.
#
#   ./run.sh [argumentos do ossim] --scen ficheiro.csv [--scen ficheiro2.csv ...]
#
# Todos os argumentos que nao sao --scen sao passados ao ossim (ver ./build/ossim --help).
# Cria ossim-<datetime>.log, basic-<datetime>.log e threads-<datetime>.log na pasta atual.
# BUILD_DIR (por omissao: build ou cmake-build-debug) indica onde estao os binarios.
# LOG_PREFIX (opcional) acrescenta um prefixo aos nomes dos logs.

usage() {
    cat <<USAGE
Uso: $0 [argumentos do ossim] --scen ficheiro.csv [--scen ficheiro2.csv ...]

Arranca o ossim, corre uma application por cada --scen (em simultaneo), termina o
ossim no fim e guarda o output em:
  ossim-<data-hora>.log     output do simulador (inclui as linhas "stats" e [RESUMO])
  basic-<data-hora>.log     output da(s) aplicacao(oes)
  threads-<data-hora>.log   lista das threads do ossim (ps -T) enquanto corre

Opcoes:
  --scen FICHEIRO     perfil .csv de uma aplicacao (obrigatorio; pode repetir)
  --cores N           numero de COREs simulados / threads core_worker  (omissao: 1)
  --sched ALGO        FIFO | RR | MLFQ                                  (omissao: FIFO)
  --quantum MS        RR: time-slice (omissao 500); MLFQ: quantum do nivel 0 (omissao 100)
  --vm ALGO           FIFO | RANDOM | LRU | NRU | CLOCK                 (omissao: FIFO)
  --vpages N          paginas virtuais por processo                     (omissao: 16)
  --pframes N         frames fisicas                                    (omissao: 10)
  --threshold N       frames livres minimas                             (omissao: 3)
  --seed N            semente do rand() (RANDOM / NRU reproduziveis)
  --nolocklog         nao imprime as linhas "Lock de ..." (o campo LOCKS= mantem-se)
  -h, --help          mostra esta ajuda

Qualquer outro argumento e passado tal e qual ao ossim.

Exemplos:
  $0 --cores 2 --sched RR --quantum 200 --vm LRU --vpages 30 --pframes 12 --threshold 1 \\
     --scen cenarios/multi/cpu_a.csv --scen cenarios/multi/cpu_b.csv --scen cenarios/multi/cpu_c.csv
  $0 --vpages 30 --pframes 4 --threshold 1 --vm CLOCK --scen cenarios/clock.csv
USAGE
}

[ $# -eq 0 ] && { usage; exit 0; }

# Separa --scen FICHEIRO (guardados em SCENS) dos restantes argumentos (para o ossim).
SCENS=""
OSSIM_ARGS=()
while [ $# -gt 0 ]; do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        --scen)
            [ $# -ge 2 ] || { echo "Erro: --scen precisa de um ficheiro." >&2; usage >&2; exit 1; }
            SCENS="$SCENS $2"; shift 2 ;;
        *) OSSIM_ARGS+=("$1"); shift ;;
    esac
done
[ -n "$SCENS" ] || { echo "Erro: indique pelo menos um --scen ficheiro.csv." >&2; usage >&2; exit 1; }
for f in $SCENS; do
    [ -f "$f" ] || { echo "Erro: ficheiro nao encontrado: $f" >&2; exit 1; }
done

if [ -z "$BUILD_DIR" ]; then
    for d in build cmake-build-debug; do
        [ -x "$d/ossim" ] && [ -x "$d/application" ] && BUILD_DIR="$d" && break
    done
fi
if [ -z "$BUILD_DIR" ] || [ ! -x "$BUILD_DIR/ossim" ] || [ ! -x "$BUILD_DIR/application" ]; then
    echo "Nao encontrei ossim e application compilados (build/ ou cmake-build-debug/)." >&2
    echo "Compile os dois alvos primeiro (ver README.md)." >&2
    exit 1
fi

STAMP=$(date +%Y%m%d-%H%M%S)
OSSIM_LOG="${LOG_PREFIX}ossim-$STAMP.log"
APP_LOG="${LOG_PREFIX}basic-$STAMP.log"
THREADS_LOG="${LOG_PREFIX}threads-$STAMP.log"

rm -f /tmp/scheduler.sock
"$BUILD_DIR/ossim" "${OSSIM_ARGS[@]}" > "$OSSIM_LOG" 2>&1 &
OSSIM_PID=$!

# Espera que o ossim crie o socket (ou falhe a arrancar).
i=0
while [ ! -S /tmp/scheduler.sock ]; do
    if ! kill -0 "$OSSIM_PID" 2>/dev/null; then
        echo "O ossim terminou ao arrancar; ver $OSSIM_LOG" >&2
        cat "$OSSIM_LOG" >&2
        exit 1
    fi
    i=$((i + 1))
    [ $i -gt 50 ] && { echo "Timeout a esperar pelo ossim" >&2; kill "$OSSIM_PID"; exit 1; }
    sleep 0.1
done

echo "ossim:       $BUILD_DIR/ossim ${OSSIM_ARGS[*]}  ->  $OSSIM_LOG"
echo "application:$SCENS  ->  $APP_LOG"

# Uma application por ficheiro, em simultaneo; todas escrevem em $APP_LOG.
APP_PIDS=""
for f in $SCENS; do
    "$BUILD_DIR/application" "$f" >> "$APP_LOG" 2>&1 &
    APP_PIDS="$APP_PIDS $!"
done

# Prova de que o ossim tem varias threads (1 linha por thread: LWP = id da thread).
sleep 0.5
if command -v ps >/dev/null 2>&1; then
    { echo "# threads do ossim (pid $OSSIM_PID):"; ps -T -p "$OSSIM_PID" -o pid,spid,comm,pcpu; } > "$THREADS_LOG" 2>&1
fi

for p in $APP_PIDS; do wait "$p"; done

# Pequena pausa para o ossim processar o fim das ligacoes; depois termina-o.
sleep 1
kill -TERM "$OSSIM_PID" 2>/dev/null
for i in $(seq 1 100); do
    kill -0 "$OSSIM_PID" 2>/dev/null || break
    sleep 0.1
done
if kill -0 "$OSSIM_PID" 2>/dev/null; then
    echo "O ossim nao terminou a tempo; kill -9" >&2
    kill -KILL "$OSSIM_PID"
fi
wait "$OSSIM_PID" 2>/dev/null

echo "Concluido."
grep -a -E "stats|RESUMO" "$OSSIM_LOG"
