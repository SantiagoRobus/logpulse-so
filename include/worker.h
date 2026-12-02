#ifndef WORKER_H
#define WORKER_H

#include "common.h"
#include "bounded_buffer.h"
#include "parser.h"
#include "shared_region.h"

#include <functional>
#include <pthread.h>
#include <string>

// Modos de ejecuciÃ³n del lector.
enum class RunMode {
    BATCH,
    LIVE
};

struct WorkerConfig {
    std::string filepath;
    RunMode mode = RunMode::BATCH;
    int num_parsers = DEFAULT_THREADS;
    int worker_index = 0;
    int status_pipe_fd = -1;

    // Se conservan estos dos accesos para el hilo publicador existente.
    // Ambos apuntan a elementos de SharedRegion.
    WorkerMetrics* shared_metrics = nullptr;
    sem_t* shm_sem = nullptr;

    // Control comÃºn de pausa y terminaciÃ³n entre coordinador y trabajadores.
    SharedRegion* shared_region = nullptr;
};

// La funciÃ³n lectora recibe la regiÃ³n compartida para consultar pausa y salida.
using LogReaderFn = std::function<bool(const std::string&,
                                       BoundedBuffer&,
                                       SharedRegion*)>;

int run_worker(const WorkerConfig& config,
               WorkerMetrics* out_local_metrics = nullptr,
               LogReaderFn custom_live_reader = nullptr);

#endif // WORKER_H
