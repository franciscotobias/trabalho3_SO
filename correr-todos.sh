#!/bin/sh
# Corre os 5 cenarios com os 5 algoritmos e guarda os logs em logs/.
#   sh correr-todos.sh                 # todos os cenarios
#   sh correr-todos.sh clock nru       # so alguns
# Usar na raiz do projeto (onde esta o run.sh). RANDOM e NRU tem aleatoriedade:
# correm 5 vezes cada. No fim, logs/resumo.txt tem as linhas "stats" de cada execucao.
mkdir -p logs

run_one() {
    nome="$1"; shift
    ./run.sh "$@" > /dev/null
    for f in ossim-*.log basic-*.log; do
        [ -f "$f" ] && mv "$f" "logs/$nome-$f"
    done
    sleep 1
}

frames_of() {
    case "$1" in
        fifo) echo 3 ;;
        *)    echo 4 ;;
    esac
}

CENARIOS="$*"
[ -n "$CENARIOS" ] || CENARIOS="fifo random lru nru clock"

for c in $CENARIOS; do
    F=$(frames_of "$c")
    echo "== cenario $c (pframes=$F)"
    for vm in FIFO LRU CLOCK; do
        run_one "$c-$vm" --vpages 30 --pframes "$F" --threshold 1 --vm "$vm" --scen "cenarios/$c.csv"
    done
    for vm in RANDOM NRU; do
        for i in 1 2 3 4 5; do
            run_one "$c-$vm-$i" --vpages 30 --pframes "$F" --threshold 1 --vm "$vm" --scen "cenarios/$c.csv"
        done
    done
done

# anomalia de Belady: o mesmo cenario FIFO com 4 frames faz MAIS faltas do que com 3
case " $CENARIOS " in
    *" fifo "*) run_one "fifo-anomalia-FIFO-4frames" --vpages 30 --pframes 4 --threshold 1 --vm FIFO --scen cenarios/fifo.csv ;;
esac

grep -a -H "stats" logs/*ossim*.log > logs/resumo.txt
echo "Concluido. Resumo em logs/resumo.txt"



# chmod +x correr-todos.sh

# ./correr-todos.sh

# corre todos ao mesmo tempo




#para correr alguns, trocar o segundo # por ./correr-todos.sh fifo lru clock