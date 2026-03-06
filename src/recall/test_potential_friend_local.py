# -*- coding: utf-8 -*-
"""
本地测试：用 pandas 读 Excel，不依赖 Spark，验证 Node2Vec + 可视化流程
"""
import os.path as osp
import pandas as pd

from conf.system import PathConfig
from utils import common_util
from recall.core.word2vec import node2vec_graph_from_edges_pandas
from recall.core.embedding_viz import visualize_embeddings


def main():
    data_path = osp.join(PathConfig.ROOT_DIR, 'data', 'okey', '好友数据.xlsx')
    if not osp.exists(data_path):
        print(f"文件不存在: {data_path}")
        return

    cfg_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', 'potential_friend', 'train.yaml')
    cfg = common_util.read_yml_as_dict(cfg_path)
    n2v_params = cfg.get('node2vec', {})
    n2v_params = {**n2v_params, 'workers': 1}  # 本地测试避免并行进程
    seed = cfg.get('seed', 1024)
    biz_name = 'okey'

    print(f"读取: {data_path}")
    pdf = pd.read_excel(data_path)
    print(f"行数: {len(pdf)}, 列: {pdf.columns.tolist()}")

    for kind_name in ('gift', 'mic'):
        pdf_kind = pdf[pdf['kind'] == kind_name]
        if pdf_kind.empty:
            print(f"kind={kind_name} 无数据，跳过")
            continue
        print(f"kind={kind_name} 数据量: {len(pdf_kind)}")

        output_name = f'potential_friend_n2v_{kind_name}'
        emb_path = node2vec_graph_from_edges_pandas(
            pdf_kind,
            u_col='user_id',
            v_col='friend_id',
            weight_col='weight',
            n2v_params=n2v_params,
            output_cols=['node_id', 'features'],
            biz_name=biz_name,
            output_name=output_name,
            seed=seed,
        )
        print(f"embedding [{kind_name}] 已保存: {emb_path}")

        out = visualize_embeddings(
            emb_path,
            id_col='node_id',
            feature_col='features',
            biz_name=biz_name,
            iteration='potential_friend',
            output_name=output_name,
            seed=seed,
        )
        if out:
            out_path, sil_score = out
            print(f"可视化 [{kind_name}] 已保存: {out_path}, 轮廓系数: {sil_score:.4f}")
        else:
            print(f"可视化 [{kind_name}] 失败或跳过")


if __name__ == '__main__':
    main()
