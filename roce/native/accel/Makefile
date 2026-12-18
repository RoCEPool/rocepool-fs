CXXFLAGS = -std=c++17 -O3 -pthread -Wall -Wextra -Werror
all: bench test_engine
bench: bench.cpp engine.hpp adapter.hpp dram.hpp ../rocepool_ga.h
	$(CXX) $(CXXFLAGS) $< -ldl -o $@
test_engine: test_engine.cpp engine.hpp
	$(CXX) $(CXXFLAGS) $< -o $@
# emu.so is rocepool_cufile.c without its call that loads the vendor
# libraries. The call is removed from the text, so the build stops if that
# line is no longer there exactly once: an emu.so that loads the real
# libraries must never be built without anyone noticing.
emu.so: ../rocepool_cufile.c ../rocepool_devmem.c emu_only.c
	@test "$$(grep -c '^        load_real();$$' $<)" = 1 || { echo "emu.so: expected exactly one 'load_real();' line in $<: update this rule" >&2; exit 1; }
	sed "s/^        load_real();$$/        \/\/ emulation only/" $< | $(CC) -I.. -O2 -fPIC -shared -Wl,-z,defs -x c - ../rocepool_devmem.c emu_only.c -o $@ -pthread -ldl
roundtrip: roundtrip.cpp adapter.hpp engine.hpp
	$(CXX) $(CXXFLAGS) $< -ldl -o $@
allocations: allocations.cpp engine.hpp
	$(CXX) -std=c++17 -pthread $< -o $@
check: all emu.so roundtrip allocations ga_soft.so test_dram
	./allocations
	env -u ROCEPOOL_PREFIX ROCEPOOL_DEV_EMU=1 ./roundtrip
	./test_engine
	python3 -m unittest -v test_scan
clean:
	rm -f bench test_engine emu.so roundtrip allocations test_dram ga_soft.so ga_verbs.so
.PHONY: all check clean

GA_SRC = ../rocepool_ga.c ../rocepool_ga_exiom.c ../rocepool_client.c ../rocepool_devmem.c ../roce_transport.c
# Built against the repository's own verbs declarations (../test_stubs), with
# SoftVerbs supplying the functions: no rdma-core headers, RDMA device or
# library is needed to build or run it.
ga_soft.so: $(GA_SRC) ../softverbs/softverbs.c ../rocepool_servers.c ../ost_tier.c ../wal.c
	$(CC) -I../test_stubs -O2 -shared -fPIC -Wl,-z,defs $^ -ldl -pthread -o $@
ga_verbs.so: $(GA_SRC)
	$(CC) -O2 -shared -fPIC -Wl,-z,defs $^ -ldl -pthread -lrdmacm -libverbs -o $@
test_dram: test_dram.cpp dram.hpp engine.hpp adapter.hpp
	$(CXX) $(CXXFLAGS) $< -ldl -o $@
demo: check
	python3 run_demo.py --scan
.PHONY: demo
