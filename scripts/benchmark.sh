#!/usr/bin/env bash
set -e

LOG_FILE="data/access.log"

echo "========================================================"
echo "  LOGPULSE - SUITE DE BENCHMARKS Y PRUEBAS DE CALIDAD"
echo "========================================================"
echo "Nucleos logicos detectados (nproc): $(nproc)"
echo ""

if [ ! -f "$LOG_FILE" ]; then
    echo "[*] Generando archivo de prueba de 1,000,000 de lineas..."
    make gen
fi

echo "--- 1. COMPARATIVA mmap() vs read() (4 hilos) ---"
./logpulse --benchmark -t 4 "$LOG_FILE"
echo ""

echo "--- 2. ESCALABILIDAD POR NUMERO DE HILOS (1, 2, 4, 8) ---"
for T in 1 2 4 8; do
    echo ">>> Ejecutando con -t $T hilos:"
    ./logpulse --benchmark -t "$T" "$LOG_FILE" | grep -E "METODO|mmap"
done
echo ""

echo "--- 3. VERIFICACION DE MEMORIA CON VALGRIND (muestra 50k lineas) ---"
./loggen -n 50000 -o data/valgrind_test.log >/dev/null
valgrind --leak-check=full --errors-for-leak-kinds=all ./logpulse --benchmark -t 4 data/valgrind_test.log 2>&1 | grep -E "definitely lost|indirectly lost|possibly lost|ERROR SUMMARY"
rm -f data/valgrind_test.log
