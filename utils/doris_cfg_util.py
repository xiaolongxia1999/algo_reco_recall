# -*- coding: utf-8 -*-
"""common.yaml 中 Doris 读写账号拆分：doris_read / doris_write；兼容旧键 doris。"""


def _section_to_mapping(section):
    if section is None:
        return {}
    if isinstance(section, dict):
        return dict(section)
    try:
        return dict(section)
    except Exception:
        return {k: section[k] for k in section}


def doris_read_props(common_cfg):
    """
    JDBC 读 Doris（Spark read、统计查询等）。
    doris_read 未配置 jdbc_fetch_size / jdbc_query_timeout 时，可从 doris_write 继承（大查询超时）。
    """
    if common_cfg is None:
        raise ValueError('common_cfg is None')
    legacy = _section_to_mapping(getattr(common_cfg, 'doris', None))
    r = _section_to_mapping(getattr(common_cfg, 'doris_read', None))
    if not r and legacy:
        return legacy
    if not r:
        raise ValueError('common.yaml 需配置 doris_read（或向下兼容顶层 doris）')
    w = _section_to_mapping(getattr(common_cfg, 'doris_write', None))
    for k in (
        'jdbc_fetch_size',
        'jdbc_query_timeout',
        'jdbc_socket_timeout_ms',
        'jdbc_connect_timeout_ms',
    ):
        if r.get(k) is None and w.get(k) is not None:
            r[k] = w[k]
    return r


def doris_write_props(common_cfg):
    """Stream load / 写中间表等；需 doris_write 账号权限。"""
    if common_cfg is None:
        raise ValueError('common_cfg is None')
    legacy = _section_to_mapping(getattr(common_cfg, 'doris_read', None))
    w = _section_to_mapping(getattr(common_cfg, 'doris_write', None))
    if not w and legacy:
        return legacy
    if not w:
        raise ValueError('common.yaml 需配置 doris_write（或向下兼容顶层 doris）')
    return w
