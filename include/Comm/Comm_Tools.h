// ===================
//  Author: Peize Lin
//  date: 2022.07.06
// ===================

#pragma once

#define LIBCOMM_HAS_SCOPED_COPY_MERGE_RANK_ORDER 1

namespace Comm
{

namespace Comm_Tools
{
	enum class Lock_Type {Lock_free, Lock_item, Lock_Process, Copy_merge};

	// Select ordered Copy_merge for exchanges initiated on this thread.
	class ScopedCopyMergeRankOrder
	{
	public:
		ScopedCopyMergeRankOrder() noexcept : previous_(enabled()) { state() = true; }
		~ScopedCopyMergeRankOrder() { state() = previous_; }
		ScopedCopyMergeRankOrder(const ScopedCopyMergeRankOrder&) = delete;
		ScopedCopyMergeRankOrder& operator=(const ScopedCopyMergeRankOrder&) = delete;
		static bool enabled() noexcept { return state(); }

	private:
		static bool &state() noexcept
		{
			static thread_local bool value = false;
			return value;
		}
		const bool previous_;
	};
}

}