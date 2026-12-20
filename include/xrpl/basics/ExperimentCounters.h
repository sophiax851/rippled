#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

namespace xrpl {

/**
 * EXPERIMENT ONLY, not for merge. Process-wide counters for a load test.
 *
 * They are written to the perf log once per interval (PerfLogImp::report). Nothing reads them to
 * make a decision, so they change what is logged and nothing else.
 */
struct ExperimentCounters
{
    using Counter = std::atomic<std::uint64_t>;

    // Ledgers this node built. Running totals, except lastBuiltSeq.
    Counter builtLedgers{0};
    Counter lastBuiltSeq{0};
    Counter txCount{0};
    Counter txBytes{0};
    Counter metaBytes{0};

    // The transaction queue and open ledger after the last built ledger. Last values, not totals.
    Counter txqCount{0};
    Counter openLedgerTxCount{0};

    // Peer send queues: the depth each message found as it was queued, all peers together. The
    // perf log resets these each time it reads them, so each line covers one interval.
    Counter sendqSamples{0};
    Counter sendqMessagesSum{0};
    Counter sendqBytesSum{0};
    Counter sendqMessagesMax{0};
    Counter sendqBytesMax{0};

    // Messages that were not queued. Running totals.
    Counter sendDroppedBusy{0};       // a relayed message dropped because the queue was busy
    Counter sendDroppedOversized{0};  // a message dropped because it was over the size limit
    Counter sendFailedOverBytes{0};   // a peer failed because its queue was over the byte limit

    // Replies to a peer's request for ledger data, objects or transactions. replyBytesMax is the
    // data bytes of the largest reply; the perf log resets it each time it reads it.
    // repliesAtLimit is how many replies stopped at the reply byte limit, a running total.
    Counter replyBytesMax{0};
    Counter repliesAtLimit{0};

    // Signature checks performed, and the time they took. Running totals.
    Counter sigTxCount{0};
    Counter sigTxNanos{0};
    Counter sigProposalCount{0};
    Counter sigProposalNanos{0};
    Counter sigValidationCount{0};
    Counter sigValidationNanos{0};

    // The steps of a signature check, timed apart. Running totals.
    // Building the signing data of a single-signed transaction (inside sigTx).
    Counter sigTxBuildCount{0};
    Counter sigTxBuildNanos{0};
    // verify(), every caller: transactions, manifests, validator lists, payment channel claims.
    // Proposals and validations do not go through it.
    Counter sigVerifyHashCount{0};     // secp256k1: the hash of the whole message
    Counter sigVerifyHashNanos{0};
    Counter sigVerifyDigestCount{0};   // secp256k1: the check of that hash, message not read
    Counter sigVerifyDigestNanos{0};
    Counter sigVerifyEd25519Count{0};  // Ed25519: hash and check in one library call
    Counter sigVerifyEd25519Nanos{0};

    /** Raise `max` to `value` if `value` is larger. */
    static void
    raise(Counter& max, std::uint64_t value) noexcept
    {
        auto seen = max.load(std::memory_order_relaxed);
        while (seen < value &&
               !max.compare_exchange_weak(seen, value, std::memory_order_relaxed))
        {
        }
    }
};

inline ExperimentCounters&
experimentCounters() noexcept
{
    static ExperimentCounters counters;
    return counters;
}

/**
 * EXPERIMENT ONLY, not for merge. Adds one to `count` and the time it was alive to `nanos` when it
 * goes out of scope.
 */
class ExperimentTimer
{
    ExperimentCounters::Counter& count_;
    ExperimentCounters::Counter& nanos_;
    std::chrono::steady_clock::time_point const start_{std::chrono::steady_clock::now()};

public:
    ExperimentTimer(ExperimentCounters::Counter& count, ExperimentCounters::Counter& nanos) noexcept
        : count_(count), nanos_(nanos)
    {
    }

    ExperimentTimer(ExperimentTimer const&) = delete;
    ExperimentTimer&
    operator=(ExperimentTimer const&) = delete;

    ~ExperimentTimer()
    {
        auto const elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start_);
        nanos_.fetch_add(
            static_cast<std::uint64_t>(elapsed.count()), std::memory_order_relaxed);
        count_.fetch_add(1, std::memory_order_relaxed);
    }
};

}  // namespace xrpl
