#ifndef MQ_MEMORY_POOL_H
#define MQ_MEMORY_POOL_H

#include "mq/locks.h"
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <atomic>
#include <vector>
#include <memory>

namespace mq {

/**
 * @brief 无碎片内存池 - Slab分配器 + 大块Arena双模式
 *
 * 核心设计：
 *
 * 【零拷贝原理】
 *   生产者调用 allocate_payload(size) 得到一块连续内存，直接写入二进制数据
 *   消息元信息中仅保存 (ptr, size, ref_count) 三字段，不复制载荷数据
 *   消费者消费时直接得到原指针（shared_ptr定制deleter，引用计数归0自动回池）
 *   全程零memcpy，仅指针/计数移动
 *
 * 【无碎片保证】
 *   1. 定长Slab池：64B/256B/1KB/4KB/16KB 五档规格，小消息按档向上取整
 *      - 每档为独立单链表 free_list，分配O(1)释放O(1)，内存可完全复用
 *      - 不产生外部碎片（同规格块互换），不产生内部碎片（取整≤规格上限）
 *   2. 大块Arena：>16KB 消息直接 mmap/aligned_alloc 按页对齐分配
 *      - 大块独立管理，释放直接归还给系统
 *   3. 所有分配通过 MemBlock 头部 magic 校验，防止野指针/重复释放
 *
 * 【线程安全】
 *   - 每档 free_list 独立 SpinLock（细粒度锁，减少竞争）
 *   - 引用计数用原子变量，共享读无锁
 *   - 大块分配用 RWSpinLock（低频）
 */
class MemoryPool {
public:
    static constexpr std::size_t MAX_PAYLOAD_SIZE = 16ull * 1024 * 1024; // 16MB硬限制
    static constexpr std::size_t SLAB_CLASSES = 5;
    static constexpr std::size_t SLAB_SIZES[SLAB_CLASSES] = {64, 256, 1024, 4096, 16384};
    static constexpr std::size_t BIG_BLOCK_THRESHOLD = SLAB_SIZES[SLAB_CLASSES - 1];
    static constexpr std::uint32_t BLOCK_MAGIC = 0x4D51424B; // "MQBK"

    /**
     * @brief 内存块头部，在分配的内存前缀
     *        用户数据指针 = header + 1
     */
    struct BlockHeader {
        std::uint32_t magic;
        std::uint32_t slab_class; // 0=大块, 1~5=slab档位
        std::size_t   data_size;  // 用户请求的实际大小
        std::size_t   block_size; // 实际分配的块大小
        std::atomic<std::uint32_t> ref_count;
        MemoryPool*   pool;
        BlockHeader*  next; // free_list 链表指针
    };

    static MemoryPool& instance();

    /**
     * @brief 分配一块载荷内存（零拷贝写入用）
     * @param size 用户需要的字节数，必须 <= MAX_PAYLOAD_SIZE
     * @return 指向用户可写区域的指针（BlockHeader之后）
     */
    void* allocate(std::size_t size);

    /**
     * @brief 增加引用计数（消费者复制消息句柄时调用）
     */
    static void add_ref(void* user_ptr) noexcept;

    /**
     * @brief 减少引用计数，归零时释放回池
     */
    static void release(void* user_ptr) noexcept;

    /**
     * @brief 辅助：构造 shared_ptr 包装（自动引用计数）
     */
    static std::shared_ptr<const std::uint8_t> make_shared_view(void* user_ptr, std::size_t size);

    /**
     * @brief 统计接口
     */
    std::size_t slab_alloc_count(std::size_t cls) const;
    std::size_t slab_free_count(std::size_t cls) const;
    std::size_t big_block_count() const;
    std::size_t total_bytes_used() const;

    /**
     * @brief 销毁所有池内存（进程退出时调用，确保无泄漏）
     */
    void shutdown();

    ~MemoryPool();

private:
    MemoryPool();
    MemoryPool(const MemoryPool&) = delete;
    MemoryPool& operator=(const MemoryPool&) = delete;

    BlockHeader* allocate_slab(std::size_t slab_class);
    void free_slab(BlockHeader* header);
    BlockHeader* allocate_big(std::size_t size);
    void free_big(BlockHeader* header);

    static BlockHeader* header_from_user(void* user_ptr) noexcept {
        return reinterpret_cast<BlockHeader*>(user_ptr) - 1;
    }
    static void* user_from_header(BlockHeader* hdr) noexcept {
        return reinterpret_cast<void*>(hdr + 1);
    }

    static std::size_t select_slab_class(std::size_t size) noexcept;

    struct alignas(CACHE_LINE_SIZE) SlabClass {
        mutable SpinLock lock;
        BlockHeader* free_list = nullptr;
        std::atomic<std::size_t> alloc_count{0};
        std::size_t block_bytes = 0;
        // 所有从此类分配的Arena基址，用于shutdown释放
        std::vector<void*> arena_bases;
    };

    SlabClass slabs_[SLAB_CLASSES];

    // 大块管理
    mutable RWSpinLock big_blocks_lock_;
    std::vector<BlockHeader*> big_blocks_;
    std::atomic<std::size_t> big_count_{0};

    std::atomic<bool> shutdown_{false};
};

} // namespace mq

#endif // MQ_MEMORY_POOL_H
