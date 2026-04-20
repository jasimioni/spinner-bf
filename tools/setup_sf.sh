#!/bin/bash

set -ex

function configure_sfnum() {
	SFNUM=$1
	
	SFID=$(sudo /opt/mellanox/iproute2/sbin/mlxdevm port show | grep "sfnum $SFNUM" | cut -f 3 -d ':' | cut -f 2 -d '/')
	sudo /opt/mellanox/iproute2/sbin/mlxdevm port function set pci/0000:03:00.0/$SFID state inactive 
	sudo /opt/mellanox/iproute2/sbin/mlxdevm port del pci/0000:03:00.0/$SFID

	sudo /opt/mellanox/iproute2/sbin/mlxdevm port add pci/0000:03:00.0 flavour pcisf pfnum 0 sfnum $SFNUM
	
	SFID=$(sudo /opt/mellanox/iproute2/sbin/mlxdevm port show | grep "sfnum $SFNUM" | cut -f 3 -d ':' | cut -f 2 -d '/')
	sudo /opt/mellanox/iproute2/sbin/mlxdevm port function set pci/0000:03:00.0/$SFID hw_addr 02:25:f2:8d:a2:${SFNUM}c trust on state active

	sleep 2
	
	SERIAL=$(egrep "^$SFNUM$" /sys/bus/auxiliary/devices/mlx5_core.sf.*/sfnum | cut -f 6 -d '/' | cut -f 3 -d '.')

	echo mlx5_core.sf.$SERIAL

	echo mlx5_core.sf.$SERIAL | sudo tee /sys/bus/auxiliary/drivers/mlx5_core.sf_cfg/unbind
	echo mlx5_core.sf.$SERIAL | sudo tee /sys/bus/auxiliary/drivers/mlx5_core.sf/bind
}

#### SET THE SWITCH MODE ####
# sudo /opt/mellanox/iproute2/sbin/devlink dev eswitch set pci/0000:03:00.0 mode legacy
# echo none | sudo tee /sys/class/net/p0/compat/devlink/encap
# /opt/mellanox/iproute2/sbin/devlink dev eswitch set pci/0000:03:00.0 mode switchdev
#############################

# sudo /opt/mellanox/iproute2/sbin/mlxdevm port add pci/0000:03:00.0 flavour pcisf pfnum 0 sfnum 4
# sudo /opt/mellanox/iproute2/sbin/mlxdevm port add pci/0000:03:00.0 flavour pcisf pfnum 0 sfnum 5
# sudo /opt/mellanox/iproute2/sbin/mlxdevm port show
# sudo /opt/mellanox/iproute2/sbin/mlxdevm port function set pci/0000:03:00.0/229613 hw_addr 02:25:f2:8d:a2:4c trust on state active
# sudo /opt/mellanox/iproute2/sbin/mlxdevm port function set pci/0000:03:00.0/229614 hw_addr 02:25:f2:8d:a2:5c trust on state active
# echo mlx5_core.sf.<next_serial> | sudo tee /sys/bus/auxiliary/drivers/mlx5_core.sf_cfg/unbind
# echo mlx5_core.sf.<next_serial> | sudo tee /sys/bus/auxiliary/drivers/mlx5_core.sf/bind
# cat /sys/bus/auxiliary/devices/mlx5_core.sf.<next_serial>/sfnum

configure_sfnum 4
configure_sfnum 5

sudo /opt/mellanox/iproute2/sbin/mlxdevm port show
