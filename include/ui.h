#ifndef UI_H
#define UI_H

#include "common.h"
#include "bounded_buffer.h"
#include "worker.h"
#include "shared_region.h"

#include <vector>
#include <string>
#include <atomic>

// Lector en vivo: recibe el control interproceso compartido.
bool read_live_inotify(const std::string& filepath,
                       BoundedBuffer& buffer,
                       SharedRegion* shm);

// Lector alternativo con read() para comparativa de fallos de página.
int run_batch_read_benchmark(const std::string& filepath,
                             int num_parsers,
                             WorkerMetrics& out_metrics);

// Exportación de métricas consolidadas a CSV.
bool export_metrics_csv(const std::string& csv_path,
                        SharedRegion* shm,
                        int num_workers);

// La bandera local global_stop solamente comunica señales al hilo de interfaz;
// la terminación interproceso se transmite mediante SharedRegion.
void run_ncurses_ui(SharedRegion* shm,
                    int num_workers,
                    std::atomic<bool>& global_stop,
                    const std::string& mode_str,
                    int threads_per_worker);

#endif // UI_H
