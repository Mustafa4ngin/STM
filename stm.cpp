#include <atomic>
#include <cstdint>
#include <iostream>
#include <random>
#include <thread>
#include <unordered_map>
#include <vector>
#include <memory>
#include <algorithm>
#include <chrono>

#include <mutex>
#include <iomanip>

struct TVar {
    std::atomic<uint64_t> version;
    std::atomic<int> value;

    explicit TVar(int initial) : version(0), value(initial) {}
};

static bool is_locked(uint64_t version) {
    return (version & 1u) != 0u;
}

static std::atomic<uint64_t> g_abort_count{0};

struct Transaction {
    std::unordered_map<TVar *, uint64_t> read_set;
    std::unordered_map<TVar *, int> write_set;

    int read(TVar &var) {
        auto write_it = write_set.find(&var);
        if (write_it != write_set.end()) {
            return write_it->second;
        }

        while (true) {
            uint64_t version_before = var.version.load(std::memory_order_acquire);
            if (is_locked(version_before)) {
                continue;
            }
            int value = var.value.load(std::memory_order_acquire);
            uint64_t version_after = var.version.load(std::memory_order_acquire);
            if (version_before == version_after && !is_locked(version_after)) {
                read_set.emplace(&var, version_before);
                return value;
            }
        }
    }

    void write(TVar &var, int value) {
        write_set[&var] = value;
    }

    bool commit() {
        std::vector<TVar *> vars;
        vars.reserve(write_set.size());
        for (const auto &entry : write_set) {
            vars.push_back(entry.first);
        }
        std::sort(vars.begin(), vars.end());

        std::unordered_map<TVar *, uint64_t> locked_versions;
        locked_versions.reserve(vars.size());

        for (TVar *var : vars) {
            uint64_t expected_version = var->version.load(std::memory_order_acquire);
            if (is_locked(expected_version)) {
                for (const auto &locked : locked_versions) {
                    locked.first->version.store(locked.second, std::memory_order_release);
                }
                return false;
            }
            uint64_t lock_version = expected_version + 1;
            if (!var->version.compare_exchange_strong(expected_version,
                                                      lock_version,
                                                      std::memory_order_acq_rel,
                                                      std::memory_order_acquire)) {
                for (const auto &locked : locked_versions) {
                    locked.first->version.store(locked.second, std::memory_order_release);
                }
                return false;
            }
            locked_versions.emplace(var, expected_version);
        }

        for (const auto &entry : read_set) {
            TVar *var = entry.first;
            uint64_t expected_version = entry.second;
            auto locked = locked_versions.find(var);
            if (locked != locked_versions.end()) {
                if (locked->second != expected_version) {
                    for (const auto &held : locked_versions) {
                        held.first->version.store(held.second, std::memory_order_release);
                    }
                    return false;
                }
            } else if (var->version.load(std::memory_order_acquire) != expected_version) {
                for (const auto &held : locked_versions) {
                    held.first->version.store(held.second, std::memory_order_release);
                }
                return false;
            }
        }

        for (const auto &entry : write_set) {
            entry.first->value.store(entry.second, std::memory_order_release);
        }

        for (const auto &locked : locked_versions) {
            locked.first->version.store(locked.second + 2, std::memory_order_release);
        }

        return true;
    }
};

struct MutexAccount {
    int balance;
    std::mutex mtx;
    explicit MutexAccount(int initial) : balance(initial) {}
};

static thread_local Transaction* g_current_transaction = nullptr;

struct ThreadContext {
    std::mt19937 rng;
    std::uniform_int_distribution<int> jitter_dist;

    ThreadContext() : rng(std::random_device{}()), jitter_dist(0, 100) {}
};

static thread_local std::unique_ptr<ThreadContext> g_thread_context;

template<typename F>
auto atomically(F&& func) {
    if (g_current_transaction) {
        auto result = func(*g_current_transaction);
        return result;
    }

    if (!g_thread_context) {
        g_thread_context = std::make_unique<ThreadContext>();
    }

    int aborts = 0;

    while (true) {
        Transaction txn;
        g_current_transaction = &txn;
        try {
            auto result = func(txn);
            if (txn.commit()) {
                g_current_transaction = nullptr;
                return result;
            }
        } catch (...) {
            g_current_transaction = nullptr;
            throw;
        }
        g_current_transaction = nullptr;
        
        aborts++;
        g_abort_count.fetch_add(1, std::memory_order_relaxed);
        int backoff = 1 << std::min(aborts, 10);
        std::this_thread::sleep_for(std::chrono::microseconds(backoff + g_thread_context->jitter_dist(g_thread_context->rng)));
    }
}

int main() {
    constexpr int thread_count = 10;
    constexpr int transactions_per_thread = 50000;
    constexpr int initial_balance = 1000;

    auto run_stm_benchmark = [&](int account_count, const char* label) {
        g_abort_count = 0;

        std::vector<std::unique_ptr<TVar>> accounts;
        accounts.reserve(account_count);
        for (int i = 0; i < account_count; ++i) {
            accounts.emplace_back(std::make_unique<TVar>(initial_balance));
        }

        int64_t initial_total = static_cast<int64_t>(account_count) * initial_balance;

        std::vector<std::thread> threads;
        threads.reserve(thread_count);

        auto start_time = std::chrono::steady_clock::now();

        for (int t = 0; t < thread_count; ++t) {
            threads.emplace_back([&accounts, t, account_count]() {
                std::mt19937 rng(static_cast<uint32_t>(t + 1) * 1337u);
                std::uniform_int_distribution<int> account_dist(0, account_count - 1);
                std::uniform_int_distribution<int> amount_dist(1, 100);

                for (int i = 0; i < transactions_per_thread; ++i) {
                    int from_idx = account_dist(rng);
                    int to_idx = account_dist(rng);
                    while (to_idx == from_idx) {
                        to_idx = account_dist(rng);
                    }
                    int amount = amount_dist(rng);

                    atomically([&](Transaction& txn) {
                        TVar &from = *accounts[from_idx];
                        TVar &to = *accounts[to_idx];

                        int from_balance = txn.read(from);
                        int to_balance = txn.read(to);

                        if (from_balance >= amount) {
                            txn.write(from, from_balance - amount);
                            txn.write(to, to_balance + amount);
                        }
                        return true;
                    });
                }
            });
        }

        for (auto &thread : threads) {
            thread.join();
        }

        auto end_time = std::chrono::steady_clock::now();
        std::chrono::duration<double> elapsed = end_time - start_time;
        double total_transactions = static_cast<double>(thread_count) * transactions_per_thread;
        double throughput = total_transactions / elapsed.count();

        int64_t final_total = 0;
        for (auto &account : accounts) {
            final_total += account->value.load(std::memory_order_acquire);
        }

        double abort_rate = static_cast<double>(g_abort_count.load()) / total_transactions;
        bool correct = (final_total == initial_total);

        std::cout << "STM " << label << ":\n";
        std::cout << "  Throughput: " << std::fixed << std::setprecision(0) << throughput << " tx/s\n";
        std::cout << "  Aborts/commit: " << std::fixed << std::setprecision(2) << abort_rate << "\n";
        std::cout << "  Correct:    " << (correct ? "YES" : "NO") << "\n\n";
    };

    auto run_mutex_benchmark = [&](int account_count, const char* label) {
        std::vector<std::unique_ptr<MutexAccount>> accounts;
        accounts.reserve(account_count);
        for (int i = 0; i < account_count; ++i) {
            accounts.emplace_back(std::make_unique<MutexAccount>(initial_balance));
        }

        int64_t initial_total = static_cast<int64_t>(account_count) * initial_balance;

        std::vector<std::thread> threads;
        threads.reserve(thread_count);

        auto start_time = std::chrono::steady_clock::now();

        for (int t = 0; t < thread_count; ++t) {
            threads.emplace_back([&accounts, t, account_count]() {
                std::mt19937 rng(static_cast<uint32_t>(t + 1) * 1337u);
                std::uniform_int_distribution<int> account_dist(0, account_count - 1);
                std::uniform_int_distribution<int> amount_dist(1, 100);

                for (int i = 0; i < transactions_per_thread; ++i) {
                    int from_idx = account_dist(rng);
                    int to_idx = account_dist(rng);
                    while (to_idx == from_idx) {
                        to_idx = account_dist(rng);
                    }
                    int amount = amount_dist(rng);

                    // Lock both accounts in consistent order to avoid deadlock
                    MutexAccount* from = accounts[from_idx].get();
                    MutexAccount* to = accounts[to_idx].get();
                    if (from > to) std::swap(from, to);

                    std::lock_guard<std::mutex> lock1(from->mtx);
                    std::lock_guard<std::mutex> lock2(to->mtx);

                    MutexAccount* actual_from = accounts[from_idx].get();
                    MutexAccount* actual_to = accounts[to_idx].get();

                    if (actual_from->balance >= amount) {
                        actual_from->balance -= amount;
                        actual_to->balance += amount;
                    }
                }
            });
        }

        for (auto &thread : threads) {
            thread.join();
        }

        auto end_time = std::chrono::steady_clock::now();
        std::chrono::duration<double> elapsed = end_time - start_time;
        double total_transactions = static_cast<double>(thread_count) * transactions_per_thread;
        double throughput = total_transactions / elapsed.count();

        int64_t final_total = 0;
        for (auto &account : accounts) {
            final_total += account->balance;
        }

        bool correct = (final_total == initial_total);

        std::cout << "Mutex " << label << ":\n";
        std::cout << "  Throughput: " << std::fixed << std::setprecision(0) << throughput << " tx/s\n";
        std::cout << "  Correct:    " << (correct ? "YES" : "NO") << "\n\n";
    };

    std::cout << "=== Benchmark: STM vs Mutex ===\n";
    std::cout << "Threads: " << thread_count << ", Transactions per thread: " << transactions_per_thread << "\n\n";

    std::cout << "--- High Contention (10 accounts) ---\n\n";
    run_stm_benchmark(10, "high contention");
    run_mutex_benchmark(10, "high contention");

    std::cout << "--- Low Contention (500 accounts) ---\n\n";
    run_stm_benchmark(500, "low contention");
    run_mutex_benchmark(500, "low contention");

    // Composition test - demonstrates transaction concatenation
    std::cout << "=== Composition Test ===\n";
    TVar acc1(100), acc2(100), acc3(100);
    
    // Define withdraw and deposit as separate functions that each use atomically
    // When composed inside another atomically(), they join the outer transaction
    auto withdraw = [](TVar& acc, int amount, Transaction& txn) -> bool {
        int bal = txn.read(acc);
        if (bal >= amount) {
            txn.write(acc, bal - amount);
            return true;
        }
        return false;
    };

    auto deposit = [](TVar& acc, int amount, Transaction& txn) {
        int bal = txn.read(acc);
        txn.write(acc, bal + amount);
    };

    // This thread tries to observe an inconsistent state (total != 300)
    std::atomic<bool> inconsistent_observed{false};
    std::atomic<bool> stop_test{false};
    
    std::thread observer([&]() {
        while (!stop_test) {
            int b1 = 0, b2 = 0, b3 = 0;
            bool success = false;
            
            try {
                success = atomically([&](Transaction& txn) {
                    b1 = txn.read(acc1);
                    b2 = txn.read(acc2);
                    b3 = txn.read(acc3);
                    return true;
                });
            } catch (...) {}

            if (success && (b1 + b2 + b3 != 300)) {
                inconsistent_observed = true;
                std::cout << "INCONSISTENCY: " << b1 << " + " << b2 << " + " << b3 << " = " << (b1+b2+b3) << "\n";
            }
            std::this_thread::sleep_for(std::chrono::microseconds(1));
        }
    });

    // Composed operation: withdraw and deposit are composed in a single atomically()
    for (int i = 0; i < 10000; ++i) {
        atomically([&](Transaction& txn) -> bool {
            if (withdraw(acc1, 10, txn)) {
                deposit(acc3, 10, txn);
                return true;
            }
            return false;
        });
    }

    stop_test = true;
    observer.join();

    std::cout << "Composition test: " << (inconsistent_observed ? "FAILED (inconsistency seen)" : "PASSED") << "\n";
    std::cout << "Final balances: " << acc1.value.load() << ", " << acc2.value.load() << ", " << acc3.value.load() << "\n";

    return 0;
}
