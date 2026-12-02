#include "common.h"
#include "worker.h"
#include "ui.h"
#include "shared_region.h"

#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <poll.h>
#include <pthread.h>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

namespace {

std::atomic<bool> g_stop{false};
std::atomic<bool> g_sigchld_received{false};


// cuando la operación es lock-free. Se verifica esa condición en compilación.
static_assert(std::atomic<bool>::is_always_lock_free,
              "Las banderas utilizadas por signal_handler deben ser lock-free");

void signal_handler(int signum) {
    if (signum == SIGINT || signum == SIGTERM) {
        g_stop.store(true, std::memory_order_relaxed);
    } else if (signum == SIGCHLD) {
        g_sigchld_received.store(true, std::memory_order_relaxed);
    }
}

bool sem_wait_nointr(sem_t* sem) {
    if (sem == nullptr) return false;
    while (sem_wait(sem) < 0) {
        if (errno == EINTR) continue;
        std::perror("sem_wait");
        return false;
    }
    return true;
}

void sem_post_checked(sem_t* sem) {
    if (sem_post(sem) < 0) std::perror("sem_post");
}

void set_worker_state(SharedRegion* shm, int worker_index, WorkerState state) {
    if (shm == nullptr || worker_index < 0 || worker_index >= shm->num_workers) return;
    if (!sem_wait_nointr(&shm->sem)) return;
    shm->workers[worker_index].state = state;
    sem_post_checked(&shm->sem);
}

struct MonitorArgs {
    SharedRegion* shm;
    int num_workers;
    std::vector<int>* pipe_read_fds;
    std::vector<pid_t>* child_pids;
};

void close_monitor_fd(struct pollfd& pfd, int& open_pipes) {
    if (pfd.fd >= 0) {
        close(pfd.fd);
        pfd.fd = -1;
        --open_pipes;
    }
}

void reap_finished_children(MonitorArgs* args) {
    for (;;) {
        int status = 0;
        const pid_t pid = waitpid(-1, &status, WNOHANG);
        if (pid == 0) return;
        if (pid < 0) {
            if (errno == EINTR) continue;
            if (errno != ECHILD) std::perror("waitpid(WNOHANG)");
            return;
        }

        for (int i = 0; i < args->num_workers; ++i) {
            if ((*args->child_pids)[static_cast<size_t>(i)] != pid) continue;

            (*args->child_pids)[static_cast<size_t>(i)] = -1;
            WorkerState final_state = WorkerState::FINISHED;
            if (WIFSIGNALED(status)) {
                final_state = WorkerState::DEAD;
            } else if (WIFEXITED(status) && WEXITSTATUS(status) != 0) {
                final_state = WorkerState::ERROR;
            }
            set_worker_state(args->shm, i, final_state);
            break;
        }
    }
}

void* status_monitor_routine(void* arg) {
    auto* args = static_cast<MonitorArgs*>(arg);
    const int n = args->num_workers;

    std::vector<struct pollfd> pfds(static_cast<size_t>(n));
    int open_pipes = 0;

    for (int i = 0; i < n; ++i) {
        const int fd = (*args->pipe_read_fds)[static_cast<size_t>(i)];
        pfds[static_cast<size_t>(i)].fd = fd;
        pfds[static_cast<size_t>(i)].events = POLLIN;
        pfds[static_cast<size_t>(i)].revents = 0;
        if (fd >= 0) ++open_pipes;
    }

    while (!g_stop.load(std::memory_order_relaxed) && open_pipes > 0) {
        const int ret = poll(pfds.data(), static_cast<nfds_t>(n), 200);
        if (ret < 0 && errno != EINTR) {
            std::perror("poll(status pipes)");
            break;
        }

        if (ret > 0) {
            for (int i = 0; i < n; ++i) {
                struct pollfd& pfd = pfds[static_cast<size_t>(i)];
                if (pfd.fd < 0 || pfd.revents == 0) continue;

                if (pfd.revents & POLLIN) {
                    StatusMessage message{};
                    ssize_t bytes_read;
                    do {
                        bytes_read = read(pfd.fd, &message, sizeof(message));
                    } while (bytes_read < 0 && errno == EINTR);

                    if (bytes_read == static_cast<ssize_t>(sizeof(message))) {
                        set_worker_state(args->shm, i, message.state);
                    } else if (bytes_read == 0) {
                        close_monitor_fd(pfd, open_pipes);
                        continue;
                    } else if (bytes_read < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
                        std::perror("read(status pipe)");
                        close_monitor_fd(pfd, open_pipes);
                        continue;
                    } else if (bytes_read > 0) {
                        std::fprintf(stderr,
                                     "Mensaje parcial en la tuberia del trabajador %d; se cierra el descriptor.\n",
                                     i);
                        close_monitor_fd(pfd, open_pipes);
                        continue;
                    }
                }

                if (pfd.fd >= 0 && (pfd.revents & (POLLHUP | POLLERR | POLLNVAL))) {
                    // Si queda un mensaje pendiente, POLLIN se procesa primero.
                    close_monitor_fd(pfd, open_pipes);
                }
            }
        }

        // La bandera permite reconocer SIGCHLD, pero waitpid se drena en cada
        // vuelta para no perder hijos si varias señales se agrupan.
        (void)g_sigchld_received.exchange(false, std::memory_order_relaxed);
        reap_finished_children(args);
    }

    // Recoger cualquier salida que haya ocurrido justo al abandonar el bucle.
    reap_finished_children(args);

    for (auto& pfd : pfds) {
        if (pfd.fd >= 0) close(pfd.fd);
    }
    return nullptr;
}

void close_pipe_fds(std::vector<int>& pipe_read_fds) {
    for (int& fd : pipe_read_fds) {
        if (fd >= 0) {
            close(fd);
            fd = -1;
        }
    }
}

void wait_for_children(std::vector<pid_t>& child_pids) {
    for (pid_t& pid : child_pids) {
        if (pid <= 0) continue;
        int status = 0;
        pid_t result;
        do {
            result = waitpid(pid, &status, 0);
        } while (result < 0 && errno == EINTR);

        if (result < 0 && errno != ECHILD) std::perror("waitpid(cleanup)");
        pid = -1;
    }
}

void print_usage(const char* prog) {
    std::cerr << "Uso: " << prog << " [-m lote|vivo] [-t hilos] <archivo1.log> [archivo2.log ...]\n"
              << "Opciones:\n"
              << "  -m <modo>    Modo de operacion: 'lote' (por defecto) o 'vivo'\n"
              << "  -t <hilos>   Hilos parseadores por archivo (1..16, por defecto 4)\n"
              << "  --benchmark  Comparar mmap() contra read()\n";
}

} // namespace

int main(int argc, char* argv[]) {
    RunMode mode = RunMode::BATCH;
    std::string mode_str = "lote";
    int num_threads = DEFAULT_THREADS;
    bool benchmark_mode = false;
    std::vector<std::string> log_files;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "-m" && i + 1 < argc) {
            mode_str = argv[++i];
            if (mode_str == "lote") {
                mode = RunMode::BATCH;
            } else if (mode_str == "vivo") {
                mode = RunMode::LIVE;
            } else {
                std::cerr << "Error: modo invalido '" << mode_str << "'. Use 'lote' o 'vivo'.\n";
                return 1;
            }
        } else if (arg == "-t" && i + 1 < argc) {
            char* end = nullptr;
            const long parsed = std::strtol(argv[++i], &end, 10);
            if (end == argv[i] || *end != '\0' || parsed < MIN_THREADS || parsed > MAX_THREADS) {
                std::cerr << "Error: numero de hilos debe estar entre "
                          << MIN_THREADS << " y " << MAX_THREADS << ".\n";
                return 1;
            }
            num_threads = static_cast<int>(parsed);
        } else if (arg == "--benchmark") {
            benchmark_mode = true;
        } else if (arg == "-h" || arg == "--help") {
            print_usage(argv[0]);
            return 0;
        } else if (!arg.empty() && arg[0] == '-') {
            std::cerr << "Error: opcion desconocida '" << arg << "'.\n";
            print_usage(argv[0]);
            return 1;
        } else {
            log_files.push_back(arg);
        }
    }

    if (log_files.empty()) {
        std::cerr << "Error: debe especificar al menos un archivo de log.\n";
        print_usage(argv[0]);
        return 1;
    }

    if (benchmark_mode) {
        WorkerConfig config;
        config.filepath = log_files[0];
        config.mode = RunMode::BATCH;
        config.num_parsers = num_threads;

        WorkerMetrics mmap_metrics{};
        WorkerMetrics read_metrics{};
        if (run_worker(config, &mmap_metrics, nullptr) != 0) return 1;
        if (run_batch_read_benchmark(log_files[0], num_threads, read_metrics) != 0) return 1;

        std::cout << "=== RESULTADOS BENCHMARK (" << log_files[0]
                  << ", hilos=" << num_threads << ") ===\n";
        std::cout << "METODO | REQS | TIEMPO_S | REQ_SEG | MINOR_FAULTS | MAJOR_FAULTS | VMRSS_KB\n";
        std::cout << "mmap   | " << mmap_metrics.total_requests << " | "
                  << mmap_metrics.elapsed_seconds << " | " << mmap_metrics.requests_per_sec << " | "
                  << mmap_metrics.minor_faults << " | " << mmap_metrics.major_faults << " | "
                  << mmap_metrics.vm_rss_kb << "\n";
        std::cout << "read   | " << read_metrics.total_requests << " | "
                  << read_metrics.elapsed_seconds << " | " << read_metrics.requests_per_sec << " | "
                  << read_metrics.minor_faults << " | " << read_metrics.major_faults << " | "
                  << read_metrics.vm_rss_kb << "\n";
        return 0;
    }

    const int num_workers = static_cast<int>(log_files.size());

    struct sigaction sa{};
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    if (sigaction(SIGINT, &sa, nullptr) < 0 ||
        sigaction(SIGTERM, &sa, nullptr) < 0 ||
        sigaction(SIGCHLD, &sa, nullptr) < 0) {
        std::perror("sigaction");
        return 1;
    }

    const size_t shm_size = sizeof(SharedRegion) +
                            static_cast<size_t>(num_workers) * sizeof(WorkerMetrics);
    const std::string shm_name = "/logpulse_shm_" + std::to_string(getpid());

    const int shm_fd = shm_open(shm_name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    if (shm_fd < 0) {
        std::perror("shm_open");
        return 1;
    }

    if (ftruncate(shm_fd, static_cast<off_t>(shm_size)) < 0) {
        std::perror("ftruncate(shm)");
        close(shm_fd);
        shm_unlink(shm_name.c_str());
        return 1;
    }

    void* shm_ptr = mmap(nullptr, shm_size, PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    close(shm_fd);
    if (shm_ptr == MAP_FAILED) {
        std::perror("mmap(shm)");
        shm_unlink(shm_name.c_str());
        return 1;
    }

    std::memset(shm_ptr, 0, shm_size);
    auto* shm = static_cast<SharedRegion*>(shm_ptr);

    if (!shared_region_init(shm, num_workers)) {
        munmap(shm_ptr, shm_size);
        shm_unlink(shm_name.c_str());
        return 1;
    }

    std::vector<int> pipe_read_fds(static_cast<size_t>(num_workers), -1);
    std::vector<pid_t> child_pids(static_cast<size_t>(num_workers), -1);
    bool startup_failed = false;

    for (int i = 0; i < num_workers; ++i) {
        int pipefd[2] = {-1, -1};
        if (pipe(pipefd) < 0) {
            std::perror("pipe");
            startup_failed = true;
            break;
        }

        std::strncpy(shm->workers[i].filename,
                     log_files[static_cast<size_t>(i)].c_str(),
                     sizeof(shm->workers[i].filename) - 1);
        shm->workers[i].state = WorkerState::STARTING;

        const pid_t pid = fork();
        if (pid < 0) {
            std::perror("fork");
            close(pipefd[0]);
            close(pipefd[1]);
            startup_failed = true;
            break;
        }

        if (pid == 0) {
            // El hijo no debe conservar los extremos de lectura heredados de
            // trabajadores anteriores, pues impedirían detectar EOF en sus pipes.
            close(pipefd[0]);
            for (int inherited_fd : pipe_read_fds) {
                if (inherited_fd >= 0) close(inherited_fd);
            }

            WorkerConfig config;
            config.filepath = log_files[static_cast<size_t>(i)];
            config.mode = mode;
            config.num_parsers = num_threads;
            config.worker_index = i;
            config.status_pipe_fd = pipefd[1];
            config.shared_metrics = &shm->workers[i];
            config.shm_sem = &shm->sem;
            config.shared_region = shm;

            const int exit_code = run_worker(config, nullptr, read_live_inotify);
            close(pipefd[1]);
            munmap(shm_ptr, shm_size);
            _exit(exit_code);
        }

        close(pipefd[1]);
        const int old_flags = fcntl(pipefd[0], F_GETFL, 0);
        if (old_flags >= 0) {
            if (fcntl(pipefd[0], F_SETFL, old_flags | O_NONBLOCK) < 0) {
                std::perror("fcntl(pipe O_NONBLOCK)");
                close(pipefd[0]);
                child_pids[static_cast<size_t>(i)] = pid;
                startup_failed = true;
                break;
            }
        }

        pipe_read_fds[static_cast<size_t>(i)] = pipefd[0];
        child_pids[static_cast<size_t>(i)] = pid;

        if (sem_wait_nointr(&shm->sem)) {
            shm->workers[i].pid = pid;
            sem_post_checked(&shm->sem);
        }
    }

    if (startup_failed) {
        std::cerr << "Error: no se pudieron crear todos los trabajadores. Cerrando los ya iniciados.\n";
        (void)shared_request_stop(shm);
        wait_for_children(child_pids);
        close_pipe_fds(pipe_read_fds);
        (void)shared_region_destroy(shm);
        munmap(shm_ptr, shm_size);
        shm_unlink(shm_name.c_str());
        return 1;
    }

    pthread_t monitor_thread{};
    MonitorArgs monitor_args{shm, num_workers, &pipe_read_fds, &child_pids};
    const int monitor_rc = pthread_create(&monitor_thread, nullptr,
                                          status_monitor_routine, &monitor_args);
    if (monitor_rc != 0) {
        std::cerr << "pthread_create(status monitor): " << std::strerror(monitor_rc) << '\n';
        (void)shared_request_stop(shm);
        wait_for_children(child_pids);
        close_pipe_fds(pipe_read_fds);
        (void)shared_region_destroy(shm);
        munmap(shm_ptr, shm_size);
        shm_unlink(shm_name.c_str());
        return 1;
    }

    // La interfaz gestiona p/q y convierte Ctrl+C/SIGTERM en una solicitud
    // compartida. global_stop solo es una bandera local del coordinador.
    run_ncurses_ui(shm, num_workers, g_stop, mode_str, num_threads);

    // Solicitud idempotente: también cubre cualquier salida de ncurses.
    (void)shared_request_stop(shm);
    g_stop.store(true, std::memory_order_relaxed);

    const int join_rc = pthread_join(monitor_thread, nullptr);
    if (join_rc != 0) {
        std::cerr << "pthread_join(status monitor): " << std::strerror(join_rc) << '\n';
    }

    wait_for_children(child_pids);

    const bool destroy_ok = shared_region_destroy(shm);
    if (!destroy_ok) {
        std::cerr << "Advertencia: hubo errores al destruir los mecanismos de sincronizacion compartidos.\n";
    }

    munmap(shm_ptr, shm_size);
    if (shm_unlink(shm_name.c_str()) < 0) std::perror("shm_unlink");

    return destroy_ok ? 0 : 1;
}
