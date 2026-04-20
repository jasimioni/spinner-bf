#!/bin/bash

MODE="${1-}"

if [[ -z "$MODE" ]]; then
	echo "Error: missing parameter. Use 'passthrough' or 'app'." >&2
	exit 1
fi

if [[ "$MODE" == "passthrough" ]]; then
    
    echo "Mode: passthrough"

    sudo ovs-vsctl del-port ovsbr3 p0
    sudo ovs-vsctl add-port ovsbr1 p0

elif [[ "$MODE" == "app" ]]; then
	echo "Mode: app"
    
    sudo ovs-vsctl del-port ovsbr1 p0
    sudo ovs-vsctl add-port ovsbr3 p0   
else
	echo "Error: invalid parameter '$MODE'. Use 'passthrough' or 'app'." >&2
	exit 1
fi
