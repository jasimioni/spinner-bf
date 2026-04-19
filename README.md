### spinner

```
meson setup build
```

```
ninja -C build
```

```
sudo ~/netflow/spinner-bf/build/spinner -a auxiliary:mlx5_core.sf.4,dv_flow_en=2 -a auxiliary:mlx5_core.sf.5,dv_flow_en=2 -- -l 60 -q 8
```
