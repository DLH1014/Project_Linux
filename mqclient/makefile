.PHONY: publish_client consume_client dlx_test
all:publish_client consume_client dlx_test
publish_client : publish_client.cc ../mqcommon/mq_proto.pb.cc ../mqcommon/mq_msg.pb.cc ../mqthird/muduo-master/examples/protobuf/codec/codec.cc
	g++ -g -std=c++11 $^ -o $@ -I../mqthird/include -I../mqthird/muduo-master -L../mqthird/build/release-cpp11/lib  -lmuduo_net -lmuduo_base -pthread -lprotobuf -lz
consume_client : consume_client.cc ../mqcommon/mq_proto.pb.cc ../mqcommon/mq_msg.pb.cc ../mqthird/muduo-master/examples/protobuf/codec/codec.cc
	g++ -g -std=c++11 $^ -o $@ -I../mqthird/include -I../mqthird/muduo-master -L../mqthird/build/release-cpp11/lib  -lmuduo_net -lmuduo_base -pthread -lprotobuf -lz
dlx_test : dlx_test.cc ../mqcommon/mq_proto.pb.cc ../mqcommon/mq_msg.pb.cc ../mqthird/muduo-master/examples/protobuf/codec/codec.cc
	g++ -g -std=c++11 $^ -o $@ -I../mqthird/include -I../mqthird/muduo-master -L../mqthird/build/release-cpp11/lib  -lmuduo_net -lmuduo_base -pthread -lprotobuf -lz
