# LogPulse — Analizador Concurrente de Logs de Servidor Web

Proyecto Final — Sistemas Operativos (Semestre 2026-2)  
Universidad Distrital Francisco José de Caldas — Facultad Tecnológica  
Tecnología en Sistematización de Datos  
Docente: Msc. Ing. Óscar Gabriel Espejo Mojica

## Integrantes
* **David Santiago Rojas Bustamante** — `20242578085` (Makefile, estructuras base, `loggen`, parseador y rankings Top-10)
* **Yeferson Alexander Fajardo Guzmán** — `20242578117` (Búfer circular acotado, pool de hilos parseadores, publicador y píldora venenosa)
* **Juan Carlos Sánchez Jiménez** — `20242578086` (Proceso coordinador, `fork()`, memoria compartida POSIX, semáforos, tuberías y señales)
* **Oscar Julian Herreño Bernal** — `20242578059` (Vigilancia con `inotify`, detección de rotación por inodo, comparativa `read()`, interfaz `ncurses` y exportación CSV)

## Requisitos y Compilación
* Instalar dependencias: `sudo apt update && sudo apt install -y build-essential libncurses-dev valgrind`
* Compilar sin advertencias: `make clean && make`
* Generar log de 1.000.000 de líneas: `make gen`
* Ejecutar en modo lote por defecto: `make run`

## Uso
* **Modo lote (`mmap()`):** `./logpulse -m lote -t 4 data/access.log`
* **Modo en vivo (`inotify` + rotación):** ejecutar `./loggen -o data/live.log -r 500 --rotar` en una terminal y `./logpulse -m vivo -t 4 data/live.log` en otra.
* **Benchmarks y pruebas de memoria:** `./scripts/benchmark.sh`

## Controles en el Panel Interactivo (`ncurses`)
* `p`: Pausar / reanudar la lectura de registros.
* `e`: Exportar métricas consolidadas a CSV.
* `Tab` / Flechas `Izquierda` o `Derecha`: Cambiar el archivo inspeccionado en el detalle Top-10.
* `q` o `Ctrl+C`: Cierre ordenado en cascada y limpieza de `/dev/shm`.

## Alcance y Limitaciones Conocidas
* Implementa el núcleo obligatorio completo de la Sección 4 del enunciado.
* El panel `ncurses` requiere una altura mínima de terminal de 26 filas para visualizar simultáneamente los trabajadores y los rankings Top-10 completos.
* La rotación por renombrado (`rename`) y recreación se detecta automáticamente comparando el inodo (`st_ino`) mediante `fstat()`/`stat()`.
