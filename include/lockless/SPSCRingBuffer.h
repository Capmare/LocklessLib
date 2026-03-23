#pragma once

#include <cstddef>
#include <array>
#include <atomic>
#include <optional>

namespace Lockless
{
#ifdef __cpp_lib_hardware_interference_size
    inline constexpr std::size_t cache_line_size = std::hardware_destructive_interference_size;
#else
    inline constexpr std::size_t cache_line_size = 64;
#endif

    // This ring buffer is designed with 2 threads access in mind, one producer and once consumer
    // This acts like a SPSC
    template <typename T, std::size_t Capacity>
    class SPSCRingBuffer final
    {
    public:

        SPSCRingBuffer() = default;
        ~SPSCRingBuffer() = default;

        SPSCRingBuffer(const SPSCRingBuffer&) = delete;
        SPSCRingBuffer& operator=(const SPSCRingBuffer&) = delete;
        SPSCRingBuffer(SPSCRingBuffer&&) noexcept = delete;
        SPSCRingBuffer& operator=(SPSCRingBuffer&&) noexcept = delete;


        [[nodiscard]] bool try_push(const T& Value);
        [[nodiscard]] bool try_push(T&& Value);
        [[nodiscard]] std::optional<T> try_pop();
        [[nodiscard]] static constexpr std::size_t capacity() noexcept;

    private:
        static constexpr size_t nextIndex(size_t currentIdx)
        {
            return (currentIdx + 1) % Capacity;
        };

        std::array<T, Capacity> m_buffer{};
        alignas(cache_line_size) std::atomic_size_t head_{};
        alignas(cache_line_size) std::atomic_size_t tail_{};
    };

    template <typename T, std::size_t Capacity>
    constexpr std::size_t SPSCRingBuffer<T, Capacity>::capacity() noexcept
    {
        return Capacity;
    }


    template <typename T, std::size_t Capacity>
    bool SPSCRingBuffer<T, Capacity>::try_push(const T& Value)
    {
        const size_t Tail = tail_.load(std::memory_order_relaxed); // own variable
        const size_t NextTail{nextIndex(Tail)};

        // Queue is full return false
        if (NextTail == head_.load(std::memory_order_acquire)) return false;

        m_buffer[Tail] = Value;
        tail_.store(NextTail, std::memory_order_release);

        return true;
    }

    template <typename T, std::size_t Capacity>
    bool SPSCRingBuffer<T, Capacity>::try_push(T&& Value)
    {
        const size_t Tail = tail_.load(std::memory_order_relaxed); // own variable
        const size_t NextTail{nextIndex(Tail)};

        // Queue is full return false
        if (NextTail == head_.load(std::memory_order_acquire)) return false;

        m_buffer[Tail] = std::move(Value);
        tail_.store(NextTail, std::memory_order_release);

        return true;
    }

    template <typename T, std::size_t Capacity>
    std::optional<T> SPSCRingBuffer<T, Capacity>::try_pop()
    {
        const auto Head = head_.load(std::memory_order_relaxed);

        if (Head == tail_.load(std::memory_order_acquire)) return std::nullopt;

        auto Value = std::move(m_buffer[Head]);
        head_.store(nextIndex(Head), std::memory_order_release);
        return Value;
    }
}
