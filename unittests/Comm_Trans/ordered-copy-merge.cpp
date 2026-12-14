// Run with four MPI processes. No timing assumptions or sleeps.
#include "Comm/Comm_Trans/Comm_Trans.h"

#include <array>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <thread>
#include <vector>

namespace
{
struct Sum
{
	double value = 0;
	std::vector<int> sources;
};
}

static int run(int rank)
{
	using Order = Comm::Comm_Tools::ScopedCopyMergeRankOrder;
	const std::array<double,4> values{1e16, -1e16, 1.0, 0.0};
	const std::array<int,4> next{2, 3, 1, MPI_PROC_NULL};
	constexpr int release = 51;
	const auto caller = std::this_thread::get_id();
	std::vector<int> arrival;
	Comm::Comm_Trans<int,double,double,Sum> transfer(MPI_COMM_WORLD);
	transfer.flag_lock_set_value = Comm::Comm_Tools::Lock_Type::Copy_merge;
	transfer.traverse_isend = [&](const double &x, int dest,
	                              std::function<void(const int&, const double&)> &put) {
		if(std::this_thread::get_id() != caller) std::abort();
		if(dest == 0) put(0,x);
	};
	transfer.init_datas_local = [&](int from) {
		return Sum{0, {from}};
	};
	transfer.set_value_recv = [&](int &&, double &&x, Sum &part) {
		if(std::this_thread::get_id() != caller) std::abort();
		const int from = part.sources.front();
		part.value += x;
		arrival.push_back(from);
		MPI_Send(nullptr, 0, MPI_BYTE, next.at(from), release, MPI_COMM_WORLD);
	};
	transfer.add_datas = [](Sum &&part, Sum &sum) {
		sum.value += part.value;
		sum.sources.push_back(part.sources.front());
	};
	bool ok = !Order::enabled();
	Sum sum;
	{
		const Order outer;
		{
			const Order inner;
			ok = ok && Order::enabled();
		}
		bool inherited = true;
		std::thread([&]{ inherited = Order::enabled(); }).join();
		ok = ok && Order::enabled() && !inherited;
		if(rank != 0)
			MPI_Recv(nullptr, 0, MPI_BYTE, 0, release, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
		transfer.communicate(values.at(rank), sum);
	}
	ok = ok && !Order::enabled() && sum.sources == std::vector<int>({0,1,2,3});
	if(rank == 0)
		ok = ok && sum.value == 1 && arrival == std::vector<int>({0,2,1,3});
	else
		ok = ok && sum.value == 0 && arrival.empty();
	int bad = !ok;
	MPI_Allreduce(MPI_IN_PLACE, &bad, 1, MPI_INT, MPI_MAX, MPI_COMM_WORLD);
	if(rank == 0) std::printf("ordered Copy_merge %s\n", bad ? "failed" : "passed");
	return bad;
}

int main(int argc, char **argv)
{
	int provided, rank, size;
	MPI_Init_thread(&argc, &argv, MPI_THREAD_FUNNELED, &provided);
	MPI_Comm_rank(MPI_COMM_WORLD, &rank);
	MPI_Comm_size(MPI_COMM_WORLD, &size);
	const int bad = size == 4 && provided >= MPI_THREAD_FUNNELED ? run(rank) : 77;
	MPI_Finalize();
	return bad;
}
