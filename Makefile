CXX = g++
CXXFLAGS = -std=c++17 -O2 -pthread -Wall -Wextra

all: stm

stm: stm.cpp
	$(CXX) $(CXXFLAGS) -o stm stm.cpp

clean:
	rm -f stm
