.PHONY: mqserver
CFLAG= -I../mqthird/include -I../mqthird/muduo-master
LFLAG= -L../mqthird/build/release-cpp11/lib -lgtest -lprotobuf -lsqlite3 -pthread -lmuduo_net -lmuduo_base -lz
mqserver:mq_server.cc ../mqcommon/mq_msg.pb.cc ../mqcommon/mq_proto.pb.cc ../mqthird/muduo-master/examples/protobuf/codec/codec.cc
	g++ -g -std=c++11 $(CFLAG) $^ -o $@  $(LFLAG)