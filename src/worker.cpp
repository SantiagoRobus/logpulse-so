#include "worker.h"
#include "shared_region.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <chrono>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

namespace {

constexpr long PUBLISH_INTERVAL_NS = 300000000L; // 300 ms
constexpr size_t CONTROL_CHECK_INTERVAL = 65536;

struct ParserThreadArgs {
    int id = 0;
    BoundedBuffer* buffer = nullptr;
    LocalStats local_stats;
    pthread_mutex_t stats_mutex{};
    bool stats_mutex_initialized = false;
};

struct PublisherThreadArgs {
    const WorkerConfig* config = nullptr;
    std::vector<ParserThreadArgs>* parser_args = nullptr;
    std::chrono::steady_clock::time_point start_time;
    struct rusage usage_before{};

    // SincronizaciÃ³n privada del publicador. No se comparte entre procesos.
    pthread_mutex_t publisher_mutex{};
    pthread_cond_t publisher_cond{};
    bool publisher_stop = false; // Acceso protegido por publisher_mutex.
    bool publisher_error = false; // Se consulta despuÃ©s de pthread_join().
};

void report_pthread_error(const char* operation, int error_code) {
    std::fprintf(stderr, "%s: %s\n", operation, std::strerror(error_code));
}

bool sem_wait_retry(sem_t* sem) {
    if (sem == nullptr) return false;
    while (sem_wait(sem) < 0) {
        if (errno == EINTR) continue;
        std::perror("sem_wait(shared metrics)");
        return false;
    }
    return true;
}

bool sem_post_checked(sem_t* sem) {
    if (sem == nullptr) return false;
    if (sem_post(sem) < 0) {
        std::perror("sem_post(shared metrics)");
        return false;
    }
    return true;
}

long read_vm_rss_kb() {
    std::ifstream status_file("/proc/self/status");
    std::string line;
    while (std::getline(status_file, line)) {
        if (line.rfind("VmRSS:", 0) == 0) {
            long rss = 0;
            if (std::sscanf(line.c_str() + 6, "%ld", &rss) == 1) {
                return rss;
            }
        }
    }
    return 0;
}

// Lee paused respetando el mutex robusto configurado por Juan.
// No modifica el estado compartido: Ãºnicamente obtiene una instantÃ¡nea coherente.
bool read_shared_pause_state(SharedRegion* shm, bool& paused) {
    paused = false;
    if (shm == nullptr) return true;

    int rc = pthread_mutex_lock(&shm->ctrl_mutex);
    if (rc == EOWNERDEAD) {
        rc = pthread_mutex_consistent(&shm->ctrl_mutex);
        if (rc != 0) {
            report_pthread_error("pthread_mutex_consistent(ctrl_mutex)", rc);
            (void)pthread_mutex_unlock(&shm->ctrl_mutex);
            return false;
        }
    } else if (rc != 0) {
        report_pthread_error("pthread_mutex_lock(ctrl_mutex)", rc);
        return false;
    }

    paused = shm->paused;
    rc = pthread_mutex_unlock(&shm->ctrl_mutex);
    if (rc != 0) {
        report_pthread_error("pthread_mutex_unlock(ctrl_mutex)", rc);
        return false;
    }
    return true;
}

void build_snapshot(const WorkerConfig& config,
                    std::vector<ParserThreadArgs>& parser_args,
                    WorkerState state,
                    std::chrono::steady_clock::time_point start_time,
                    const struct rusage& usage_before,
                    WorkerMetrics& out) {
    LocalStats total_stats;
    for (auto& parser : parser_args) {
        if (!parser.stats_mutex_initialized) continue;
        const int lock_rc = pthread_mutex_lock(&parser.stats_mutex);
        if (lock_rc != 0) {
            report_pthread_error("pthread_mutex_lock(stats_mutex)", lock_rc);
            continue;
        }
        total_stats.merge_from(parser.local_stats);
        const int unlock_rc = pthread_mutex_unlock(&parser.stats_mutex);
        if (unlock_rc != 0) {
            report_pthread_error("pthread_mutex_unlock(stats_mutex)", unlock_rc);
        }
    }

    const auto now = std::chrono::steady_clock::now();
    const double elapsed = std::chrono::duration<double>(now - start_time).count();

    struct rusage usage_now{};
    if (getrusage(RUSAGE_SELF, &usage_now) < 0) {
        std::perror("getrusage");
        std::memset(&usage_now, 0, sizeof(usage_now));
    }

    std::memset(&out, 0, sizeof(WorkerMetrics));
    out.pid = getpid();
    std::strncpy(out.filename, config.filepath.c_str(), sizeof(out.filename) - 1);
    out.state = state;
    out.elapsed_seconds = elapsed;
    out.requests_per_sec = (elapsed > 0.0)
        ? (static_cast<double>(total_stats.total_requests) / elapsed)
        : 0.0;
    out.minor_faults = usage_now.ru_minflt - usage_before.ru_minflt;
    out.major_faults = usage_now.ru_majflt - usage_before.ru_majflt;
    out.vm_rss_kb = read_vm_rss_kb();

    total_stats.export_to_shared(out);
}

bool publish_snapshot(PublisherThreadArgs* args) {
    const WorkerConfig& config = *args->config;
    if (config.shared_metrics == nullptr || config.shm_sem == nullptr) return true;

    bool paused = false;
    if (!read_shared_pause_state(config.shared_region, paused)) {
        // No se publica un estado potencialmente inconsistente.
        return false;
    }

    const WorkerState state = paused ? WorkerState::PAUSED : WorkerState::RUNNING;
    WorkerMetrics snapshot{};
    build_snapshot(config,
                   *args->parser_args,
                   state,
                   args->start_time,
                   args->usage_before,
                   snapshot);

    if (!sem_wait_retry(config.shm_sem)) return false;
    *config.shared_metrics = snapshot;
    return sem_post_checked(config.shm_sem);
}

bool add_nanoseconds(struct timespec& deadline, long nanoseconds) {
    if (nanoseconds < 0) return false;
    deadline.tv_sec += nanoseconds / 1000000000L;
    deadline.tv_nsec += nanoseconds % 1000000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec += 1;
        deadline.tv_nsec -= 1000000000L;
    }
    return true;
}

void* parser_thread_routine(void* arg) {
    auto* args = static_cast<ParserThreadArgs*>(arg);

    for (;;) {
        LogItem item = args->buffer->pop();
        if (item.is_poison_pill) break;

        const int lock_rc = pthread_mutex_lock(&args->stats_mutex);
        if (lock_rc != 0) {
            report_pthread_error("pthread_mutex_lock(stats_mutex)", lock_rc);
            continue;
        }
        (void)parse_log_line(item.line, args->local_stats);
        const int unlock_rc = pthread_mutex_unlock(&args->stats_mutex);
        if (unlock_rc != 0) {
            report_pthread_error("pthread_mutex_unlock(stats_mutex)", unlock_rc);
        }
    }

    return nullptr;
}

void* publisher_thread_routine(void* arg) {
    auto* args = static_cast<PublisherThreadArgs*>(arg);

    for (;;) {
        struct timespec deadline{};
        if (clock_gettime(CLOCK_MONOTONIC, &deadline) < 0) {
            std::perror("clock_gettime(CLOCK_MONOTONIC)");
            args->publisher_error = true;
            break;
        }
        if (!add_nanoseconds(deadline, PUBLISH_INTERVAL_NS)) {
            std::fprintf(stderr, "Plazo invalido para el publicador\n");
            args->publisher_error = true;
            break;
        }

        int rc = pthread_mutex_lock(&args->publisher_mutex);
        if (rc != 0) {
            report_pthread_error("pthread_mutex_lock(publisher_mutex)", rc);
            args->publisher_error = true;
            break;
        }

        bool publish_due = false;
        bool stop = false;
        while (!args->publisher_stop) {
            rc = pthread_cond_timedwait(&args->publisher_cond,
                                        &args->publisher_mutex,
                                        &deadline);
            if (rc == ETIMEDOUT) {
                publish_due = true;
                break;
            }
            if (rc == 0) {
                // Puede ser una seÃ±al anticipada o un despertar espurio.
                // Se vuelve a comprobar publisher_stop usando el mismo plazo.
                continue;
            }

            report_pthread_error("pthread_cond_timedwait(publisher_cond)", rc);
            args->publisher_error = true;
            break;
        }
        stop = args->publisher_stop;

        const int unlock_rc = pthread_mutex_unlock(&args->publisher_mutex);
        if (unlock_rc != 0) {
            report_pthread_error("pthread_mutex_unlock(publisher_mutex)", unlock_rc);
            args->publisher_error = true;
            break;
        }

        if (stop || args->publisher_error) break;
        if (publish_due && !publish_snapshot(args)) {
            args->publisher_error = true;
            break;
        }
    }

    return nullptr;
}

bool initialize_publisher_sync(PublisherThreadArgs& args) {
    int rc = pthread_mutex_init(&args.publisher_mutex, nullptr);
    if (rc != 0) {
        report_pthread_error("pthread_mutex_init(publisher_mutex)", rc);
        return false;
    }

    pthread_condattr_t cond_attr;
    rc = pthread_condattr_init(&cond_attr);
    if (rc != 0) {
        report_pthread_error("pthread_condattr_init(publisher_cond)", rc);
        (void)pthread_mutex_destroy(&args.publisher_mutex);
        return false;
    }

    rc = pthread_condattr_setclock(&cond_attr, CLOCK_MONOTONIC);
    if (rc != 0) {
        report_pthread_error("pthread_condattr_setclock(CLOCK_MONOTONIC)", rc);
        (void)pthread_condattr_destroy(&cond_attr);
        (void)pthread_mutex_destroy(&args.publisher_mutex);
        return false;
    }

    rc = pthread_cond_init(&args.publisher_cond, &cond_attr);
    const int attr_destroy_rc = pthread_condattr_destroy(&cond_attr);
    if (attr_destroy_rc != 0) {
        report_pthread_error("pthread_condattr_destroy(publisher_cond)", attr_destroy_rc);
    }
    if (rc != 0) {
        report_pthread_error("pthread_cond_init(publisher_cond)", rc);
        (void)pthread_mutex_destroy(&args.publisher_mutex);
        return false;
    }
    return true;
}

void stop_publisher(PublisherThreadArgs& args, pthread_t publisher_thread) {
    int rc = pthread_mutex_lock(&args.publisher_mutex);
    if (rc == 0) {
        args.publisher_stop = true;
        rc = pthread_cond_signal(&args.publisher_cond);
        if (rc != 0) report_pthread_error("pthread_cond_signal(publisher_cond)", rc);
        const int unlock_rc = pthread_mutex_unlock(&args.publisher_mutex);
        if (unlock_rc != 0) {
            report_pthread_error("pthread_mutex_unlock(publisher_mutex)", unlock_rc);
        }
    } else {
        report_pthread_error("pthread_mutex_lock(publisher_mutex) while stopping", rc);
        // Si no fue posible seÃ±alizar, el hilo saldrÃ¡ al alcanzar su timeout.
    }

    rc = pthread_join(publisher_thread, nullptr);
    if (rc != 0) report_pthread_error("pthread_join(publisher_thread)", rc);

    const int cond_rc = pthread_cond_destroy(&args.publisher_cond);
    if (cond_rc != 0) report_pthread_error("pthread_cond_destroy(publisher_cond)", cond_rc);
    const int mutex_rc = pthread_mutex_destroy(&args.publisher_mutex);
    if (mutex_rc != 0) report_pthread_error("pthread_mutex_destroy(publisher_mutex)", mutex_rc);
}

bool wait_for_reader_permission(SharedRegion* shm, bool& stop_requested) {
    if (shared_wait_if_paused(shm)) return true;
    stop_requested = shared_stop_requested(shm);
    return false;
}

bool default_batch_mmap_reader(const std::string& filepath,
                               BoundedBuffer& buffer,
                               SharedRegion* shm) {
    const int fd = open(filepath.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        std::perror("open batch log");
        return false;
    }

    struct stat st{};
    if (fstat(fd, &st) < 0) {
        std::perror("fstat batch log");
        close(fd);
        return false;
    }

    if (st.st_size < 0) {
        std::fprintf(stderr, "Tamano de archivo invalido: %s\n", filepath.c_str());
        close(fd);
        return false;
    }

    const size_t file_size = static_cast<size_t>(st.st_size);
    if (file_size == 0) {
        close(fd);
        return true;
    }

    void* mapped = mmap(nullptr, file_size, PROT_READ, MAP_PRIVATE, fd, 0);
    if (mapped == MAP_FAILED) {
        std::perror("mmap batch log");
        close(fd);
        return false;
    }

    if (madvise(mapped, file_size, MADV_SEQUENTIAL) < 0) {
        // madvise es una optimizaciÃ³n; su fallo no impide procesar el archivo.
        std::perror("madvise(MADV_SEQUENTIAL)");
    }

    const char* data = static_cast<const char*>(mapped);
    size_t line_start = 0;
    bool stop_requested = false;
    bool read_ok = true;

    for (size_t i = 0; i < file_size; ++i) {
        // TambiÃ©n se comprueba dentro de lÃ­neas muy largas para responder
        // a una solicitud de terminaciÃ³n sin tener que esperar al siguiente '\n'.
        if ((i % CONTROL_CHECK_INTERVAL) == 0) {
            if (!wait_for_reader_permission(shm, stop_requested)) {
                if (!stop_requested) read_ok = false;
                break;
            }
        }

        if (data[i] == '\n') {
            // La espera se realiza antes de insertar el siguiente registro.
            if (!wait_for_reader_permission(shm, stop_requested)) {
                if (!stop_requested) read_ok = false;
                break;
            }

            LogItem item;
            item.line.assign(data + line_start, i - line_start);
            item.is_poison_pill = false;
            buffer.push(std::move(item));
            line_start = i + 1;
        }
    }

    if (read_ok && !stop_requested && line_start < file_size) {
        if (wait_for_reader_permission(shm, stop_requested)) {
            LogItem item;
            item.line.assign(data + line_start, file_size - line_start);
            item.is_poison_pill = false;
            buffer.push(std::move(item));
        } else if (!stop_requested) {
            read_ok = false;
        }
    }

    if (munmap(mapped, file_size) < 0) std::perror("munmap batch log");
    close(fd);
    return read_ok;
}

void notify_status_pipe(const WorkerConfig& config, WorkerState state, const char* msg) {
    if (config.status_pipe_fd < 0) return;

    StatusMessage message{};
    message.worker_pid = getpid();
    message.worker_index = config.worker_index;
    message.state = state;
    std::strncpy(message.detail, msg, sizeof(message.detail) - 1);

    const char* data = reinterpret_cast<const char*>(&message);
    size_t remaining = sizeof(message);
    while (remaining > 0) {
        const ssize_t written = write(config.status_pipe_fd, data, remaining);
        if (written > 0) {
            data += written;
            remaining -= static_cast<size_t>(written);
            continue;
        }
        if (written < 0 && errno == EINTR) continue;
        if (written < 0) std::perror("write(status pipe)");
        break;
    }
}

void destroy_parser_mutexes(std::vector<ParserThreadArgs>& thread_args, int count) {
    for (int i = 0; i < count; ++i) {
        if (!thread_args[static_cast<size_t>(i)].stats_mutex_initialized) continue;
        const int rc = pthread_mutex_destroy(&thread_args[static_cast<size_t>(i)].stats_mutex);
        if (rc != 0) report_pthread_error("pthread_mutex_destroy(stats_mutex)", rc);
        thread_args[static_cast<size_t>(i)].stats_mutex_initialized = false;
    }
}

} // namespace

int run_worker(const WorkerConfig& config,
               WorkerMetrics* out_local_metrics,
               LogReaderFn custom_live_reader) {
    const auto start_time = std::chrono::steady_clock::now();

    struct rusage usage_before{};
    if (getrusage(RUSAGE_SELF, &usage_before) < 0) {
        std::perror("getrusage(before)");
        std::memset(&usage_before, 0, sizeof(usage_before));
    }

    notify_status_pipe(config, WorkerState::STARTING, "Iniciando trabajador");

    BoundedBuffer buffer(BUFFER_CAPACITY);
    int num_threads = config.num_parsers;
    if (num_threads < MIN_THREADS) num_threads = MIN_THREADS;
    if (num_threads > MAX_THREADS) num_threads = MAX_THREADS;

    std::vector<pthread_t> parser_threads(static_cast<size_t>(num_threads));
    std::vector<ParserThreadArgs> thread_args(static_cast<size_t>(num_threads));

    int created_parsers = 0;
    bool parser_creation_ok = true;
    for (int i = 0; i < num_threads; ++i) {
        ParserThreadArgs& args = thread_args[static_cast<size_t>(i)];
        args.id = i;
        args.buffer = &buffer;

        int rc = pthread_mutex_init(&args.stats_mutex, nullptr);
        if (rc != 0) {
            report_pthread_error("pthread_mutex_init(stats_mutex)", rc);
            parser_creation_ok = false;
            break;
        }
        args.stats_mutex_initialized = true;

        rc = pthread_create(&parser_threads[static_cast<size_t>(i)],
                            nullptr,
                            parser_thread_routine,
                            &args);
        if (rc != 0) {
            report_pthread_error("pthread_create(parser)", rc);
            parser_creation_ok = false;
            break;
        }
        ++created_parsers;
    }

    if (!parser_creation_ok) {
        buffer.send_poison_pills(created_parsers);
        for (int i = 0; i < created_parsers; ++i) {
            const int rc = pthread_join(parser_threads[static_cast<size_t>(i)], nullptr);
            if (rc != 0) report_pthread_error("pthread_join(parser after create failure)", rc);
        }
        destroy_parser_mutexes(thread_args, created_parsers + 1);
        notify_status_pipe(config, WorkerState::ERROR, "Fallo creando hilos parseadores");
        return 1;
    }

    PublisherThreadArgs publisher_args;
    publisher_args.config = &config;
    publisher_args.parser_args = &thread_args;
    publisher_args.start_time = start_time;
    publisher_args.usage_before = usage_before;

    const bool publisher_required =
        (config.shared_metrics != nullptr && config.shm_sem != nullptr);
    bool publisher_started = false;
    bool publisher_setup_ok = true;
    pthread_t publisher_thread{};

    if (publisher_required) {
        if (!initialize_publisher_sync(publisher_args)) {
            publisher_setup_ok = false;
            notify_status_pipe(config, WorkerState::ERROR,
                               "No fue posible inicializar el publicador");
        } else {
            const int rc = pthread_create(&publisher_thread,
                                          nullptr,
                                          publisher_thread_routine,
                                          &publisher_args);
            if (rc != 0) {
                report_pthread_error("pthread_create(publisher)", rc);
                publisher_setup_ok = false;
                (void)pthread_cond_destroy(&publisher_args.publisher_cond);
                (void)pthread_mutex_destroy(&publisher_args.publisher_mutex);
                notify_status_pipe(config, WorkerState::ERROR,
                                   "Fallo creando hilo publicador");
            } else {
                publisher_started = true;
            }
        }
    }

    notify_status_pipe(config, WorkerState::RUNNING, "Procesando archivo");

    bool read_ok = false;
    if (config.mode == RunMode::LIVE && custom_live_reader) {
        read_ok = custom_live_reader(config.filepath, buffer, config.shared_region);
    } else {
        read_ok = default_batch_mmap_reader(config.filepath, buffer, config.shared_region);
    }

    // Se insertan las pÃ­ldoras despuÃ©s de que el productor haya terminado.
    // Los consumidores no se pausan: pueden vaciar el bÃºfer para permitir
    // que todas las pÃ­ldoras entren incluso si el bÃºfer estaba lleno.
    buffer.send_poison_pills(num_threads);

    bool parser_join_ok = true;
    for (int i = 0; i < num_threads; ++i) {
        const int rc = pthread_join(parser_threads[static_cast<size_t>(i)], nullptr);
        if (rc != 0) {
            report_pthread_error("pthread_join(parser)", rc);
            parser_join_ok = false;
        }
    }

    if (publisher_started) {
        stop_publisher(publisher_args, publisher_thread);
    }

    WorkerState final_state =
        (read_ok && parser_join_ok && publisher_setup_ok &&
         (!publisher_started || !publisher_args.publisher_error))
            ? WorkerState::FINISHED
            : WorkerState::ERROR;

    WorkerMetrics final_metrics{};
    build_snapshot(config, thread_args, final_state,
                   start_time, usage_before, final_metrics);

    if (config.shared_metrics != nullptr && config.shm_sem != nullptr) {
        if (sem_wait_retry(config.shm_sem)) {
            *config.shared_metrics = final_metrics;
            if (!sem_post_checked(config.shm_sem)) final_state = WorkerState::ERROR;
        } else {
            final_state = WorkerState::ERROR;
        }
        // Reflejar cualquier error ocurrido al escribir la instantÃ¡nea final.
        final_metrics.state = final_state;
    }

    if (out_local_metrics != nullptr) *out_local_metrics = final_metrics;

    destroy_parser_mutexes(thread_args, num_threads);

    notify_status_pipe(config, final_state,
                       final_state == WorkerState::FINISHED ? "Finalizado" : "Finalizado con errores");

    return final_state == WorkerState::FINISHED ? 0 : 1;
}
