#!/bin/sh

input(){
	jq -c -n '[
		["2025-09-18T01:10:25.012345Z", 42.195, 599, true],
		["2025-09-17T01:10:25.012345Z",  3.776, 634, false],
		["2025-09-17T01:10:25.012345Z",   null, 634, false]
	]' |
		jq -c '.[]'
}

def=$(
	printf '%s	' \
		'timestamp:Timestamp(Microsecond, None):false' \
		'speed:Float64:true' \
		'id:Int64:false' \
		'is_active:Boolean:false' \
		| sed 's/.$//'
)

export ENV_FIELD_DEF="${def}"

input | ./compact-jsons2arrow
