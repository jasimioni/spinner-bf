#!/bin/bash

# 1. Deactivate
sudo /opt/mellanox/iproute2/sbin/mlxdevm port function set pci/0000:03:00.0/229612 state inactive
sudo /opt/mellanox/iproute2/sbin/mlxdevm port function set pci/0000:03:00.0/229613 state inactive

# 2. Delete
sudo /opt/mellanox/iproute2/sbin/mlxdevm port del pci/0000:03:00.0/229612
sudo /opt/mellanox/iproute2/sbin/mlxdevm port del pci/0000:03:00.0/229613

# 3. Re-add
sudo /opt/mellanox/iproute2/sbin/mlxdevm port add pci/0000:03:00.0 flavour pcisf pfnum 0 sfnum 4
sudo /opt/mellanox/iproute2/sbin/mlxdevm port add pci/0000:03:00.0 flavour pcisf pfnum 0 sfnum 5

# 4. Activate (This triggers the 'attachment')
sudo /opt/mellanox/iproute2/sbin/mlxdevm port function set pci/0000:03:00.0/229613 state active
sudo /opt/mellanox/iproute2/sbin/mlxdevm port function set pci/0000:03:00.0/229614 state active
