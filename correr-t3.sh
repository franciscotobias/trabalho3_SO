#!/bin/bash
# Trabalho 3: corre as simulacoes de demonstracao e guarda os logs em logs/t3/.
#
#   ./correr-t3.sh                # tudo (~3 min)
#   ./correr-t3.sh matriz         # 3 escalonadores x 5 algoritmos de VM (3 apps de memoria, 2 cores)
#   ./correr-t3.sh cores          # 1, 2 e 3 cores com 3 apps CPU-bound (mostra o paralelismo real)
#   ./correr-t3.sh sched          # FIFO vs RR vs MLFQ com a mistura CPU + interativas
#   ./correr-t3.sh unico          # as 5 simulacoes de 1 aplicacao do Trabalho 2 (--cores 1)
#   ./correr-t3.sh locks          # 1 simulacao pequena COM as linhas "Lock de ..." (logs/t3/locks-*)
#
# As simulacoes grandes correm com --nolocklog (sem as linhas "Lock de ...", o campo LOCKS=
# de cada linha mantem-se) para os logs nao ficarem enormes.
#
# No fim, logs/t3/resumo.txt tem uma linha por simulacao. RANDOM e NRU usam --seed 1
# (reproduziveis); retire o --seed para ver a variacao entre execucoes.
cd "$(dirname "$0")" || exit 1
mkdir -p logs/t3
RESUMO=logs/t3/resumo.txt

MEM="--scen cenarios/multi/mem_a.csv --scen cenarios/multi/mem_b.csv --scen cenarios/multi/mem_c.csv"
CPU="--scen cenarios/multi/cpu_a.csv --scen cenarios/multi/cpu_b.csv --scen cenarios/multi/cpu_c.csv"
IO="--scen cenarios/multi/cpu_a.csv --scen cenarios/multi/io_a.csv --scen cenarios/multi/io_b.csv"

# run_one NOME "args do ossim" "--scen ..."
run_one() {
    nome="$1"; oargs="$2"; scens="$3"
    LOG_PREFIX="logs/t3/$nome-" ./run.sh $NL $oargs $scens > /dev/null
    oss=$(ls -t logs/t3/"$nome"-ossim-*.log | head -1)
    app=$(ls -t logs/t3/"$nome"-basic-*.log | head -1)
    st=$(grep -a "\[RESUMO\] VM " "$oss" | sed 's/.*\[RESUMO\] //')
    tt=$(grep -a "\[RESUMO\] tempo total" "$oss" | sed 's/.*tempo total do simulador: //; s/; escalonador.*//')
    el=$(grep -a "^Application" "$app" | sed 's/Application \([^ ]*\) .*Elapsed: \([0-9.]*\) seconds.*/\1=\2s/' | tr '\n' ' ')
    printf "%-28s | %s | total: %s | %s\n" "$nome" "$st" "$tt" "$el" | tee -a "$RESUMO"
    sleep 1
}

modo="${1:-tudo}"
NL="--nolocklog"
[ "$modo" = "tudo" ] && : > "$RESUMO"
[ "$modo" != "tudo" ] && echo "# modo $modo" >> "$RESUMO"

if [ "$modo" = tudo ] || [ "$modo" = matriz ]; then
    echo "== matriz: escalonador x substituicao de paginas (mem_a+mem_b+mem_c, 2 cores)"
    for sched in FIFO RR MLFQ; do
        for vm in FIFO RANDOM LRU NRU CLOCK; do
            run_one "matriz-$sched-$vm" \
              "--cores 2 --sched $sched --quantum 100 --vm $vm --seed 1 --vpages 30 --pframes 12 --threshold 1" "$MEM"
        done
    done
fi

if [ "$modo" = tudo ] || [ "$modo" = cores ]; then
    echo "== cores: 1, 2 e 3 cores (cpu_a+cpu_b+cpu_c, FIFO, LRU)"
    for n in 1 2 3; do
        run_one "cores-$n" "--cores $n --sched FIFO --vm LRU --vpages 30 --pframes 12 --threshold 1" "$CPU"
    done
fi

if [ "$modo" = tudo ] || [ "$modo" = sched ]; then
    echo "== sched: FIFO vs RR vs MLFQ (cpu_a + io_a + io_b, 1 core)"
    run_one "sched-FIFO" "--cores 1 --sched FIFO --vm LRU --vpages 30 --pframes 12 --threshold 1" "$IO"
    run_one "sched-RR"   "--cores 1 --sched RR --quantum 100 --vm LRU --vpages 30 --pframes 12 --threshold 1" "$IO"
    run_one "sched-MLFQ" "--cores 1 --sched MLFQ --quantum 100 --vm LRU --vpages 30 --pframes 12 --threshold 1" "$IO"
fi

if [ "$modo" = tudo ] || [ "$modo" = unico ]; then
    echo "== unico: cenarios de 1 aplicacao (Trabalho 2) no simulador concorrente"
    for c in fifo random lru nru clock; do
        F=4; [ "$c" = fifo ] && F=3
        vm=$(echo "$c" | tr a-z A-Z)
        run_one "unico-$c-$vm" "--cores 1 --sched FIFO --vm $vm --seed 1 --vpages 30 --pframes $F --threshold 1" \
                "--scen cenarios/$c.csv"
    done
fi
if [ "$modo" = tudo ] || [ "$modo" = locks ]; then
    echo "== locks: simulacao pequena COM log de locks (2 cores, RR, CLOCK, mem_a + mem_b)"
    NL=""
    run_one "locks" "--cores 2 --sched RR --quantum 100 --vm CLOCK --seed 1 --vpages 30 --pframes 8 --threshold 1" \
            "--scen cenarios/multi/mem_a.csv --scen cenarios/multi/mem_b.csv"
fi
echo "Concluido. Resumo em $RESUMO"
