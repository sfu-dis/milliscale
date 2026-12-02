#include <iostream>
#include <memory>
#include <stdexcept>

#include "../../dbcore/ringbuffer.h"
#include "../../dbcore/versionbuffer.h"

void check(bool condition, const char* message) {
    if (!condition)
        throw std::runtime_error(message);
}

void test_ringbuffer() {
    char memory[32]{};
    RingBuffer ring(memory, sizeof(memory));

    check(ring.peek_front() == nullptr, "Ring should start empty");

    check(ring.try_reserve(16) == memory,
          "First allocation should start at the beginning");
    check(ring.try_reserve(16) == memory + 16,
          "Second allocation should fill the ring");
    check(ring.try_reserve(1) == nullptr,
          "Full ring should reject allocations");

    check(ring.evict(16) == memory,
          "Should evict the oldest allocation");
    check(ring.peek_front() == memory + 16,
          "Front should advance");

    check(ring.try_reserve(8) == memory,
          "Allocation should wrap to the beginning");
}

void test_versionbuffer() {
    auto memory = std::make_unique<char[]>(VERSION_BUFFER_CAPACITY);
    VersionBuffer buffer(memory.get());

    check(buffer.allocate(0) == nullptr,
          "Zero-sized request should fail");
    check(buffer.allocate(size_t(VERSION_BUFFER_CAPACITY) + 1) == nullptr,
          "Oversized request should fail");

    check(buffer.allocate(64) == memory.get(),
          "First allocation should start at the beginning");
    check(buffer.allocate(128) == memory.get() + 64,
          "Second allocation should follow the first");
}

void test_replace_reuses_holes() {
    char memory[128]{};
    RingBuffer ring(memory, sizeof(memory));

    check(ring.try_reserve(128) == memory, "Fill ring");

    // Replace 100 occupied bytes with 60: leaves a 40-byte hole.
    check(ring.replace(16, 100, 0, 60) == memory + 16,
          "Replacement starts at requested offset");
    check(ring.free_bytes_at(76) == 40,
          "Replacement leaves 40-byte hole");
    check(ring.free_bytes_at(90) == 26,
          "Lookup inside hole returns remaining bytes");

    // Reuse the same span: 60 occupied + 40 free -> 80 occupied.
    check(ring.replace(16, 100, 40, 80) == memory + 16,
          "Replacement consumes existing hole");
    check(ring.free_bytes_at(76) == 0,
          "Old hole no longer marks occupied bytes free");
    check(ring.free_bytes_at(96) == 20,
          "New leftover is 20 bytes");

    // Consume the remaining hole entirely.
    check(ring.replace(96, 20, 20, 20) == memory + 96,
          "Can allocate entirely from a hole");
    check(ring.free_bytes_at(96) == 0,
          "Exact fit removes hole");

    // No holes remain. Eviction checks that used returned to 128.
    check(ring.evict(128) == memory,
          "Hole reuse restores full occupancy");
    check(ring.peek_front() == nullptr,
          "Draining all occupied bytes empties ring");
    check(ring.try_reserve(128) == memory,
          "Empty ring can be filled again");
}

void test_replace_rejects_invalid_spans() {
    char memory[128]{};
    RingBuffer ring(memory, sizeof(memory));

    check(ring.try_reserve(128) == memory, "Fill ring");
    check(ring.replace(16, 80, 0, 40) == memory + 16,
          "Create a 40-byte hole");

    check(ring.replace(16, 80, 40, 0) == nullptr,
          "Reject zero-sized replacement");
    check(ring.replace(16, 80, 40, 81) == nullptr,
          "Reject request larger than reclaimed span");
    check(ring.replace(129, 1, 0, 1) == nullptr,
          "Reject location beyond scan");
    check(ring.replace(120, 16, 0, 8) == nullptr,
          "Reject span extending beyond scan");
    check(ring.replace(16, 80, 81, 40) == nullptr,
          "Reject free bytes exceeding reclaimed span");
    check(ring.replace(0, 128, 0, 128) == nullptr,
          "Reject removing more occupied bytes than exist");

    check(ring.free_bytes_at(56) == 40,
          "Failed replacements preserve existing hole");

    check(ring.replace(16, 80, 40, 80) == memory + 16,
          "Valid replacement still works after failures");
    check(ring.evict(128) == memory,
          "Failed replacements did not corrupt occupancy");
    check(ring.peek_front() == nullptr,
          "Ring is empty after draining");
}

int main() {
    try {
        test_ringbuffer();
        test_versionbuffer();
        test_replace_reuses_holes();
        test_replace_rejects_invalid_spans();
        std::cout << "All tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Test failed: " << error.what() << '\n';
        return 1;
    }
}