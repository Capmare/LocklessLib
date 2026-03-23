//
// Created by capmare on 3/22/26.
//
#pragma once
#include <array>
#include <atomic>
#include <cstdio>
#include <optional>

namespace Lockless
{

#ifdef __cpp_lib_hardware_interference_size
    inline constexpr std::size_t cache_line_size = std::hardware_destructive_interference_size;
#else
    inline constexpr std::size_t cache_line_size = 64;
#endif

    template <typename T, size_t Capacity>
    class MPSCRingBuffer final
    {
        struct Slot
        {
            T Data;
            std::atomic_bool Ready{};
        };

    public:
        MPSCRingBuffer() = default;
        ~MPSCRingBuffer() = default;

        MPSCRingBuffer(const MPSCRingBuffer&) = delete;
        MPSCRingBuffer& operator=(const MPSCRingBuffer&) = delete;
        MPSCRingBuffer(MPSCRingBuffer&&) noexcept = delete;
        MPSCRingBuffer& operator=(MPSCRingBuffer&&) noexcept = delete;

        [[nodiscard]] bool try_push(const T& value);
        [[nodiscard]] bool try_push(T&& value);
        [[nodiscard]] std::optional<T> try_pop();
        [[nodiscard]] static constexpr std::size_t capacity() noexcept;

    private:
        static constexpr size_t nextIndex(size_t CurrentIdx)
        {
            return (CurrentIdx + 1) % Capacity;
        };

        std::array<Slot,Capacity> m_buffer{};
        alignas(cache_line_size) std::atomic_size_t head_{};
        alignas(cache_line_size) std::atomic_size_t tail_{};

    };

    template <typename T, size_t Capacity>
    constexpr std::size_t MPSCRingBuffer<T, Capacity>::capacity() noexcept
    {
        return Capacity;
    }

    template <typename T, size_t Capacity>
    bool MPSCRingBuffer<T, Capacity>::try_push(const T& value)
    {
        auto LoadedTail = tail_.load(std::memory_order_relaxed);
        while (true)
        {
            const auto NextTail = nextIndex(LoadedTail);
            if (NextTail == head_.load(std::memory_order_acquire)) return false;

            if (tail_.compare_exchange_weak(LoadedTail, NextTail,std::memory_order_acq_rel))
            {
                m_buffer[LoadedTail].Data = value;
                m_buffer[LoadedTail].Ready.store(true, std::memory_order_release);
                return true;
            }
        }
    }

    template <typename T, size_t Capacity>
    bool MPSCRingBuffer<T, Capacity>::try_push(T&& value)
    {
        auto Tail = tail_.load(std::memory_order_relaxed);
        while (true)
        {
            const auto NextTail = nextIndex(Tail);
            if (NextTail == head_.load(std::memory_order_acquire)) return false;

            if (tail_.compare_exchange_weak(Tail, NextTail,std::memory_order_acq_rel))
            {
                m_buffer[Tail].Data = std::move(value);
                m_buffer[Tail].Ready.store(true, std::memory_order_release);
                return true;
            }
        }
    }

    template <typename T, size_t Capacity>
    std::optional<T> MPSCRingBuffer<T, Capacity>::try_pop()
    {
        const auto Head = head_.load(std::memory_order_relaxed);

        if (Head == tail_.load(std::memory_order_acquire)) return std::nullopt;

        // Consumer is not finished writing
        if (!m_buffer[Head].Ready.load(std::memory_order_acquire)) return std::nullopt;

        T Value = std::move(m_buffer[Head].Data);

        // Reset slot and advance
        m_buffer[Head].Ready.store(false, std::memory_order_release);
        head_.store(nextIndex(Head),std::memory_order_release);

        return Value;
    }
}
