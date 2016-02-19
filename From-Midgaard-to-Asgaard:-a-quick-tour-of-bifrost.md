**Bifrost is a bridge between processing tasks, to help you build real-time DSP pipelines.**

Bifrost connects `tasks` together by shared `ring buffers`. The concept is that a user writes a JSON file, `my_pipeline.json`, that describes how tasks should be connected. For example:

```json
{
	"__pipeline__": {
		"__name__": "ADP-Pipeline",
		"__tasks__": {
			"FromDisk": {
				"__class__": "std/FileRead",
				"gulp_size":              1,
				"filename":       "test_input.dat"
			},
			"ToDisk": {
				"__class__": "std/FileWrite",
				"__inputs__": {
					"data": "FromDisk.data"
				},
				"gulp_size":              1,
				"filename":       "test_output.dat",
				"guarantee_reads":     true
			}
		}
	}
}
```

This JSON file describes a pipeline to read from a file, using a `task` called `FromDisk`, and write to a file, using a task called `ToDisk`. The two tasks are connected together automatically by a `ring buffer`. 

A pipeline is be started by launching bifrost with the JSON file as an argument:

```
 >> bifrost_launch my_pipeline.json
```

upon launch, bifrost will:
* parse the JSON, 
* figure out how tasks are connected, 
* set up the ring buffers between the tasks
* start the tasks (in threads)
* bind the tasks to cores
* start logging and ZMQ broadcasting

Most importantly, the resulting pipeline elegant, efficient and high performance, *and* suitable for real-time processing.

The vision for bifrost is to build up an ecosystem of useful tasks (correlation, beamforming, filtering, pulsar pipelines etc), and utilities (logging, real-time data 'scopes', file format handling), that can be reused by the community. This is similar in approach to the CASPER toolflow for FPGAs, or to GnuRadio (which is conceptually very similar).

We'll now go on to give a quick breakdown of the main classes defined and used in bifrost, and introduce some nomenclature (our naming scheme). Briefly, there are:

* `pipeline`: what bifrost is all about, a framework to connect together processing `tasks`
* `tasks`: an processing thread in a pipeline that does something to data
* `ring buffers`: objects that connect `tasks` together
* `plugins`: a flexible piece of code that is run as a `task`
* `broadcasts`: monitoring and logging output, using ZMQ

## Tasks

**A task does something to the data stream**. For example, you could have bifrost instantiate an FFT `task` that takes the Fourier transform of the input stream. To do so, you would need to write an FFT `plugin`. 

Each processing `thread` runs a `task`. A `task` is an instance of a `plugin`.  

A `plugin` is a piece of C++ code with some bifrost hooks added in. A `plugin` is compiled into a shared library (*.so on Linux, *.dylib on Mac), which can then be called by the bifrost pipeline.

## Ring buffer

**Ring buffers connect tasks.** The ring buffer is a single, memory contiguous allocation, and can be located in either host (CPU) or device (GPU) memory. It is thread safe.

The ring buffer is conceptually a region of memory, from `[0 -> N bytes]` with 'ghost region' that is used for overlap. The ghost region size is set by the maximum read/write request size.

The buffer size is set by the `max gulp * buffer factor`.

## Data flow

CPUs and GPUs run code very differently to streaming architectures like FPGAs, so we don't think of signals flowing and moving on every clock. Think of it more as 'chunks' of data being passed around by `tasks`, via the `ring buffers`.

A chunk of data in bifrost is called a `frame`. The `frame size` is the number of elements inside a frame, and is set to something that is logical for whatever the data is (e.g. the length of an FFT window). The `frame` has an N-dimensional `frame shape`, metadata of which is propagated along the pipeline. 

Data enters and exits ring buffers in `gulps`. The `gulp size` is the number of frames that is read at once; reading one frame at a time is often not efficient.

Processing bottlenecks are a major concern for real-time processing, and different applications prefer different `ring buffer` overflow behaviours. The two 'plumbing' options available in bifrost can be thought of as 'aqueducts' and 'pipes'. *In a pipe*, if there is a blockage, the pipeline will back up and grind to a halt. However, water is guaranteed through from start to finish. *In an aqueduct*, if there is a blockage, then you will lose water, but the rest of the aqueduct-line will carry on regardless.

In bifrost, the aqueduct-style where data reads are not guaranteed is the default behaviour. So, if a bit of your pipeline is lagging for a split-second, you'll lose some data, but the rest of the pipeline won't really care. The waterpipe-style behaviour can be enforced by setting the `guaranteed read` option to True in the JSON file. This would be important for example on file writing.

## Creating a plugin

To create a plugin, you'll need to define firstly define a C++ header `my_plugin.hpp`, and include bifrost:

```cpp
/* header.hpp */
#include <bifrost/ConsumerTask.hpp>

```

In your main file, you'll need to create a constructor, which has
* names of inputs
* names of outputs
* shape of inputs

And an `::init` method and a `::process` method. Here is an example showing reading and writing a file:

#### FileRead.hpp

```cpp
#pragma once

#include <bifrost/ConsumerTask.hpp>

#include <iostream> // Debugging only
#include <fstream>

typedef std::tuple<>     input_types;
typedef std::tuple<char // data
                   >     output_types;

class FileRead
	: public ConsumerTask2<input_types,output_types> {
	typedef  ConsumerTask2<input_types,output_types> super_type;
public:
	FileRead(Pipeline*     pipeline,
	        const Object* definition);
	virtual void init();
	virtual void process();
private:
	std::ifstream _file;
};
```


#### FileRead.cpp

```cpp

#include "FileRead.hpp"

#include <string>

Task* create(Pipeline*     pipeline,
             const Object* definition) {
	return new FileRead(pipeline, definition);
}

FileRead::FileRead(Pipeline*     pipeline,
                     const Object* definition)
	: super_type({},
	             {"data"},
	             pipeline, definition) {}
void FileRead::init() {
	super_type::init();
	std::string filename = lookup_string(params(), "filename");
	_file.open(filename);
}

void FileRead::process() {
    
    auto& output = this->get_output<0>();
    auto block = output.open();
    _file.read(&block[0], block.size_bytes());
    
    if(!_file) {
        block.set_nframe(_file.gcount());
    }
}
```

#### FileWrite.hpp

```cpp

#pragma once

#include <bifrost/ConsumerTask.hpp>

#include <iostream> // Debugging only
#include <fstream>

typedef std::tuple<char // data
                   >     input_types;
typedef std::tuple<>     output_types;

class FileWrite
	: public ConsumerTask2<input_types,output_types> {
	typedef  ConsumerTask2<input_types,output_types> super_type;
public:
	FileWrite(Pipeline*     pipeline,
	        const Object* definition);
	virtual void init();
	virtual void process();
private:
	std::ofstream _file;
};
```

#### FileWrite.cpp

```cpp

#include "FileWrite.hpp"

#include <string>

Task* create(Pipeline*     pipeline,
             const Object* definition) {
	return new FileWrite(pipeline, definition);
}

FileWrite::FileWrite(Pipeline*     pipeline,
                     const Object* definition)
	: super_type({"data"},
	             {},
	             pipeline, definition) {}
void FileWrite::init() {
	super_type::init();
	std::string filename = lookup_string(params(), "filename");
	_file.open(filename);
}
void FileWrite::process() {
	std::cout << this->name() << "::process()" << std::endl;
	auto const& data_input = this->get_input<0>();
	std::cout << "** " << data_input.ring()->tail() << ", " << data_input.ring()->head() << std::endl;
	std::cout << "** " << data_input.frame0() << std::endl;
	_file.write(&data_input[0], data_input.size_bytes());
	_file.flush();
}
```

you would then compile this into a library; here's an example makefile

#### Makefile

```make
BIFROST_DIR  ?= ../..
BIFROST_LIB  ?= $(BIFROST_DIR)/lib/libbifrost.so
BIFROST_HDR  ?= $(BIFROST_DIR)/include # TODO: Not sure that this works as intended
VERSION_FILE ?= $(BIFROST_DIR)/src/plugin.version
CUDA_DIR  = /Developer/NVIDIA/CUDA-7.5
CUDA_LIBS = -L$(CUDA_DIR)/lib -lcudart
INCLUDE      += -I$(BIFROST_DIR)/include -I$(CUDA_DIR)/include
CXX_FLAGS    += -g -Wall -O3 -std=c++11 -fPIC 
NVCC_FLAGS   += -g -Xcompiler "-Wall -fPIC" -O3 -std=c++11
SO_EXT      ?= so
SO_FLAG     ?= -install_name

FileWrite.$(SO_EXT): FileWrite.o FileWrite.hpp $(BIFROST_LIB) $(BIFROST_HDR)
	g++ -shared -o $@ -Wl,$(SO_FLAG),$@.1 $(CXX_FLAGS) $(INCLUDE) $(CUDA_LIBS) $(BIFROST_LIB) -lzmq  $<

FileRead.$(SO_EXT): FileRead.o FileRead.hpp $(BIFROST_LIB) $(BIFROST_HDR)
	g++ -shared -o $@ -Wl,$(SO_FLAG),$@.1 $(CXX_FLAGS) $(INCLUDE) $(CUDA_LIBS) $(BIFROST_LIB) -lzmq  $<

clean:
	rm -f *.so
	rm -f *.o
.PHONY: clean
```

and finally, once you've compiled and installed the libraries, you can write yourself a JSON file to run the pipeline:

#### my_pipeline.json

```json
{
	"__pipeline__": {
		"__name__": "ADP-Pipeline",
		"__tasks__": {
			"FromDisk": {
				"__class__": "std/FileRead",
				"gulp_size":              1,
				"filename":       "test_input.dat"
			},
			"ToDisk": {
				"__class__": "std/FileWrite",
				"__inputs__": {
					"data": "FromDisk.data"
				},
				"gulp_size":              1,
				"filename":       "test_output.dat",
				"guarantee_reads":     true
			}
		}
	}
}
```

And you can run it by
```
 >> bifrost_launch my_pipeline.json
```

