Bifrost connects ’tasks’ together by shared ring buffers, similar to HASHPIPE or PSRDADA. The concept is that a user writes a JSON file, `my_pipeline.json`, that describes how tasks should be connected. The long-term vision would be to have a simulink-like interface, which generates the JSON file. Here's an example file:
```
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

This JSON file describes a pipeline to read from a file, using a task called `FromDisk`, and write to a file, using a task called `ToDisk`. The two tasks are connected together by a ring buffer. 

This pipeline would be started by running

```
 >> bifrost_launch my_pipeline.json
```

and bifrost will:
* parse the JSON, 
* figure out how tasks are connected, 
* set up the ring buffers, 
* start the tasks (in threads), 
* bind the tasks to cores
* start logging and ZMQ broadcast


## Tasks