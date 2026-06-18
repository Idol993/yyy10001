#include "mq/memory_pool.h"
#include <cstdio>
#include <stdexcept>
#include <algorithm>

namespace mq {

constexpr std::size_t MemoryPool::SLAB_SIZES[SLAB_CLASSES];

MemoryPool& MemoryPool::instance() {
    static MemoryPool pool;
    return pool;
}

MemoryPool::MemoryPool() {
    for (std::size_t i = 0; i < SLAB_CLASSES; ++i) {
        slabs_[i].block_bytes = SLAB_SIZES[i] + sizeof(BlockHeader);
    }
}

MemoryPool::~MemoryPool() {
    shutdown();
}

std::size_t MemoryPool::select_slab_class(std::size_t size) noexcept {
    // 线性查找（仅5档，可接受）；若超过最大档位返回 SLAB_CLASSES 表示走大块
    for (std::size_t i = 0; i < SLAB_CLASSES; ++i) {
        if (size <= SLAB_SIZES[i]) return i;
    }
    return SLAB_CLASSES;
}

MemoryPool::BlockHeader* MemoryPool::allocate_slab(std::size_t cls) {
    SlabClass& sc = slabs_[cls];
    LockGuard<SpinLock> guard(sc.lock);

    if (sc.free_list) {
        // free_list非空：O(1)摘取头节点
        BlockHeader* hdr = sc.free_list;
        sc.free_list = hdr->next;
        hdr->next = nullptr;
        hdr->ref_count.store(1, std::memory_order_relaxed);
        sc.alloc_count.fetch_add(1, std::memory_order_relaxed);
        return hdr;
    }

    // free_list空：批量分配Arena（一次分配256块，减少syscall次数）
    constexpr std::size_t BLOCKS_PER_ARENA = 256;
    const std::size_t total_bytes = BLOCKS_PER_ARENA * sc.block_bytes;
    void* arena = std::aligned_alloc(CACHE_LINE_SIZE, total_bytes);
    if (!arena) {
        throw std::bad_alloc();
    }
    sc.arena_bases.push_back(arena);

    // 在Arena内构造所有BlockHeader并联入free_list（跳过第0块，立即返回）
    std::uint8_t* base = reinterpret_cast<std::uint8_t*>(arena);
    for (std::size_t i = BLOCKS_PER_ARENA - 1; i >= 1; --i) {
        BlockHeader* hdr = reinterpret_cast<BlockHeader*>(base + i * sc.block_bytes);
        hdr->magic = BLOCK_MAGIC;
        hdr->slab_class = static_cast<std::uint32_t>(cls + 1);
        hdr->block_size = sc.block_bytes;
        hdr->ref_count.store(0, std::memory_order_relaxed);
        hdr->pool = this;
        hdr->next = sc.free_list;
        sc.free_list = hdr;
    }
    // 第0块：直接返回
    BlockHeader* first = reinterpret_cast<BlockHeader*>(base);
    first->magic = BLOCK_MAGIC;
    first->slab_class = static_cast<std::uint32_t>(cls + 1);
    first->block_size = sc.block_bytes;
    first->ref_count.store(1, std::memory_order_relaxed);
    first->pool = this;
    first->next = nullptr;
    sc.alloc_count.fetch_add(1, std::memory_order_relaxed);
    return first;
}

void MemoryPool::free_slab(BlockHeader* hdr) {
    const std::size_t cls = hdr->slab_class - 1;
    if (cls >= SLAB_CLASSES) return;
    SlabClass& sc = slabs_[cls];
    LockGuard<SpinLock> guard(sc.lock);
    // 重新挂入free_list头部（LIFO策略，提高CPU缓存命中率）
    hdr->next = sc.free_list;
    hdr->ref_count.store(0, std::memory_order_relaxed);
    sc.free_list = hdr;
    sc.alloc_count.fetch_sub(1, std::memory_order_relaxed);
}

MemoryPool::BlockHeader* MemoryPool::allocate_big(std::size_t size) {
    const std::size_t total_bytes = sizeof(BlockHeader) + size;
    const std::size_t aligned_bytes = (total_bytes + 4095ull) & ~4095ull; // 页对齐
    void* raw = std::aligned_alloc(4096, aligned_bytes);
    if (!raw) throw std::bad_alloc();

    BlockHeader* hdr = reinterpret_cast<BlockHeader*>(raw);
    hdr->magic = BLOCK_MAGIC;
    hdr->slab_class = 0; // 0表示大块
    hdr->data_size = size;
    hdr->block_size = aligned_bytes;
    hdr->ref_count.store(1, std::memory_order_relaxed);
    hdr->pool = this;
    hdr->next = nullptr;

    // 记录到大块列表（独占写锁，低频操作）
    {
        LockGuard<RWSpinLock> wlock(big_blocks_lock_);
        big_blocks_.push_back(hdr);
    }
    big_count_.fetch_add(1, std::memory_order_relaxed);
    return hdr;
}

void MemoryPool::free_big(BlockHeader* hdr) {
    // 从大块列表移除（共享读 + 条件独占写，先确认存在再写）
    {
        SharedLockGuard<RWSpinLock> rlock(big_blocks_lock_);
        bool found = false;
        for (auto* p : big_blocks_) {
            if (p == hdr) { found = true; break; }
        }
        if (!found) return;
    }
    {
        LockGuard<RWSpinLock> wlock(big_blocks_lock_);
        auto it = std::find(big_blocks_.begin(), big_blocks_.end(), hdr);
        if (it != big_blocks_.end()) {
            big_blocks_.erase(it);
        }
    }
    big_count_.fetch_sub(1, std::memory_order_relaxed);
    std::free(hdr);
}

void* MemoryPool::allocate(std::size_t size) {
    if (size == 0 || size > MAX_PAYLOAD_SIZE) {
        throw std::invalid_argument("MemoryPool::allocate: invalid size");
    }
    if (shutdown_.load(std::memory_order_acquire)) {
        throw std::runtime_error("MemoryPool is shutting down");
    }

    BlockHeader* hdr;
    const std::size_t cls = select_slab_class(size);
    if (cls < SLAB_CLASSES) {
        hdr = allocate_slab(cls);
        hdr->data_size = size;
    } else {
        hdr = allocate_big(size);
    }
    return user_from_header(hdr);
}

void MemoryPool::add_ref(void* user_ptr) noexcept {
    if (!user_ptr) return;
    BlockHeader* hdr = header_from_user(user_ptr);
    if (hdr->magic != BLOCK_MAGIC) return; // 野指针保护
    hdr->ref_count.fetch_add(1, std::memory_order_relaxed);
}

void MemoryPool::release(void* user_ptr) noexcept {
    if (!user_ptr) return;
    BlockHeader* hdr = header_from_user(user_ptr);
    if (hdr->magic != BLOCK_MAGIC) return;

    const uint32_t prev = hdr->ref_count.fetch_sub(1, std::memory_order_acq_rel);
    if (prev == 1) {
        // 引用计数归零，回池
        MemoryPool* pool = hdr->pool;
        if (!pool) {
            std::free(hdr);
            return;
        }
        if (hdr->slab_class == 0) {
            pool->free_big(hdr);
        } else {
            pool->free_slab(hdr);
        }
    }
}

std::shared_ptr<const std::uint8_t> MemoryPool::make_shared_view(void* user_ptr, std::size_t /*size*/) {
    if (!user_ptr) return nullptr;
    add_ref(user_ptr);
    return std::shared_ptr<const std::uint8_t>(
        reinterpret_cast<const std::uint8_t*>(user_ptr),
        [](const std::uint8_t* p) noexcept {
            release(const_cast<std::uint8_t*>(p));
        }
    );
}

std::size_t MemoryPool::slab_alloc_count(std::size_t cls) const {
    if (cls >= SLAB_CLASSES) return 0;
    return slabs_[cls].alloc_count.load(std::memory_order_relaxed);
}

std::size_t MemoryPool::slab_free_count(std::size_t cls) const {
    if (cls >= SLAB_CLASSES) return 0;
    const SlabClass& sc = slabs_[cls];
    LockGuard<SpinLock> guard(const_cast<SpinLock&>(sc.lock));
    std::size_t count = 0;
    for (BlockHeader* p = sc.free_list; p; p = p->next) ++count;
    return count;
}

std::size_t MemoryPool::big_block_count() const {
    return big_count_.load(std::memory_order_relaxed);
}

std::size_t MemoryPool::total_bytes_used() const {
    std::size_t total = 0;
    for (std::size_t i = 0; i < SLAB_CLASSES; ++i) {
        total += slab_alloc_count(i) * slabs_[i].block_bytes;
    }
    SharedLockGuard<RWSpinLock> rlock(big_blocks_lock_);
    for (auto* hdr : big_blocks_) total += hdr->block_size;
    return total;
}

void MemoryPool::shutdown() {
    if (shutdown_.exchange(true, std::memory_order_acq_rel)) return;

    // 释放所有slab arena
    for (std::size_t i = 0; i < SLAB_CLASSES; ++i) {
        SlabClass& sc = slabs_[i];
        LockGuard<SpinLock> guard(sc.lock);
        for (void* base : sc.arena_bases) {
            std::free(base);
        }
        sc.arena_bases.clear();
        sc.free_list = nullptr;
        sc.alloc_count.store(0, std::memory_order_relaxed);
    }

    // 释放所有大块
    LockGuard<RWSpinLock> wlock(big_blocks_lock_);
    for (auto* hdr : big_blocks_) {
        std::free(hdr);
    }
    big_blocks_.clear();
    big_count_.store(0, std::memory_order_relaxed);
}

} // namespace mq
