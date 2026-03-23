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
    class MPMCRingBuffer
    {
        struct Slot
        {
            T Data;
            std::atomic_size_t Sequence{};
        };

        static constexpr size_t BufferMask = Capacity - 1;
        static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be power of 2");

    public:
        MPMCRingBuffer() {
            for (size_t i = 0; i < Capacity; ++i)
                m_buffer[i].Sequence.store(i, std::memory_order_relaxed);
        }
        ~MPMCRingBuffer() = default;

        MPMCRingBuffer(const MPMCRingBuffer&) = delete;
        MPMCRingBuffer& operator=(const MPMCRingBuffer&) = delete;
        MPMCRingBuffer(MPMCRingBuffer&&) noexcept = delete;
        MPMCRingBuffer& operator=(MPMCRingBuffer&&) noexcept = delete;

        [[nodiscard]] bool try_push(const T& Value);
        [[nodiscard]] bool try_push(T&& Value);
        [[nodiscard]] std::optional<T> try_pop();
        [[nodiscard]] constexpr size_t capacity() const noexcept { return Capacity; }

    private:
        std::array<Slot, Capacity> m_buffer{};
        alignas(cache_line_size) std::atomic_size_t head_{};
        alignas(cache_line_size) std::atomic_size_t tail_{};

    };

    template <typename T, size_t Capacity>
    bool MPMCRingBuffer<T, Capacity>::try_push(const T& Value)
    {
        auto Tail = tail_.load(std::memory_order_relaxed);
        while (true)
        {
            auto& Slot = m_buffer[Tail & BufferMask];
            auto Sequence = Slot.Sequence.load(std::memory_order_acquire);
            auto Diff = static_cast<ssize_t>(Sequence) - static_cast<ssize_t>(Tail);
            if (Diff == 0)
            {
                if (tail_.compare_exchange_weak(Tail,Tail + 1,std::memory_order_acq_rel))
                {
                    Slot.Data = Value;
                    Slot.Sequence.store(Tail+ 1, std::memory_order_release);
                    return true;
                }

            }
            else if (Diff < 0)
            {
                return false;
            }
            else
            {
                Tail = tail_.load(std::memory_order_relaxed);
            }
        }


    }

    template <typename T, size_t Capacity>
    bool MPMCRingBuffer<T, Capacity>::try_push(T&& Value)
    {
        auto Tail = tail_.load(std::memory_order_relaxed);
        while (true)
        {
            auto& Slot = m_buffer[Tail & BufferMask];
            auto Sequence = Slot.Sequence.load(std::memory_order_acquire);
            auto Diff = static_cast<ssize_t>(Sequence) - static_cast<ssize_t>(Tail);
            if (Diff == 0)
            {
                if (tail_.compare_exchange_weak(Tail,Tail + 1,std::memory_order_acq_rel))
                {
                    Slot.Data = std::move(Value);
                    Slot.Sequence.store(Tail+ 1, std::memory_order_release);
                    return true;
                }

            }
            else if (Diff < 0)
            {
                return false;
            }
            else
            {
                Tail = tail_.load(std::memory_order_relaxed);
            }
        }

    }

    template <typename T, size_t Capacity>
    std::optional<T> MPMCRingBuffer<T, Capacity>::try_pop()
    {
        auto Head = head_.load(std::memory_order_relaxed);
        while (true)
        {
            auto& Slot = m_buffer[Head & BufferMask];
            auto Sequence = Slot.Sequence.load(std::memory_order_acquire);
            auto Diff = static_cast<ssize_t>(Sequence) - static_cast<ssize_t>(Head + 1);
            if (Diff == 0)
            {
                if (head_.compare_exchange_weak(Head,Head + 1,std::memory_order_acq_rel))
                {
                    T Value = std::move(Slot.Data);
                    Slot.Sequence.store(Head + BufferMask + 1, std::memory_order_release);
                    return Value;
                }

            }
            else if (Diff < 0)
            {
                return std::nullopt;
            }
            else
            {
                Head = head_.load(std::memory_order_relaxed);
            }
        }


    }
}
