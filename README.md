# Facebook et le trafic référent des réseaux sociaux (2015–2025)

**Auteurs** : VALONY Anne Laure — ZAHORA Jennifer

**Prérequis** : compte Onyxia, service `vscode-pyspark` avec rôle Kubernetes *admin*, AWS CLI, kubectl, identifiants S3 valides. Spark 3.5, Python ≥ 3.10 pour Spark et Python 3.13 pour dbt. Dépendances dbt dans `src/dbt/requirements.txt`. `psutil` facultatif pour la mesure mémoire Spark.

**Jeu de données** : StatCounter Global Stats, *Social Media Stats* par pays, tous appareils. 132 CSV mensuels de janvier 2015 à décembre 2025, stockés dans `src/data/raw/`. Source : https://gs.statcounter.com/social-media-stats. Licence : CC BY-SA 3.0, © StatCounter. Téléchargement : 21/11/2026. Taille : 3,106 Mo (2,962 Mio). Les données mesurent le trafic web référent, et non le nombre d'utilisateurs.

**Problématique** : entre 2015 et 2025, Facebook a-t-il perdu sa domination du trafic web référent issu des réseaux sociaux, dans quels pays et au profit de quelles plateformes ? Nous comparons les parts annuelles moyennes et les plateformes dominantes par pays.

**Chemins S3** (`BUCKET=$KUBERNETES_NAMESPACE`, buckets personnels distincts, contrat commun dans `src/CONTRACT.md`).

| Brut | Traité |
|---|---|
| `s3://$BUCKET/bronze/statcounter/` | `silver/social_share/`, `gold/facebook_decline/`, `gold/facebook_decline_summary/`, `gold/facebook_decline_csv/`, `scale_test/{x1,x100}/` |

**Reproduction**

```bash
# 0. Environnement
git clone https://github.com/jenzah/bigdata-project.git
cd bigdata-project
export BUCKET="$KUBERNETES_NAMESPACE"
export S3_ENDPOINT_URL="https://${AWS_S3_ENDPOINT#https://}"

# 1. Ingestion Bronze commune
bash k8s/create-config.sh
kubectl apply -f k8s/job-upload-bronze.yaml
kubectl wait --for=condition=complete job/upload-bronze --timeout=600s
kubectl logs job/upload-bronze -c download
kubectl logs job/upload-bronze -c upload
aws s3 ls s3://$BUCKET/bronze/statcounter/ \
  --endpoint-url "$S3_ENDPOINT_URL" --summarize
kubectl delete job upload-bronze
kubectl delete configmap s3-config
kubectl delete secret s3-credentials

# 2. Bronze -> Silver (Spark)
python src/spark/silver.py

# 3. Silver -> Gold (Spark)
python src/spark/gold.py

# 4. Pipeline DuckDB/dbt (Silver, Gold, export S3)
python -m venv ~/work/.venvs/bigdata-dbt
source ~/work/.venvs/bigdata-dbt/bin/activate
pip install -r src/dbt/requirements.txt
bash src/dbt/run_pipeline.sh

# 5a. Benchmark DuckDB/dbt x1
(cd src/dbt && python benchmark_dbt.py)
deactivate

# 5b. Benchmark Spark x1 / x100
python src/spark/make_scale_data.py --factor 100 --out /tmp/scale_x100
aws s3 cp /tmp/scale_x100 s3://$BUCKET/scale_test/x100/bronze/ \
  --recursive --endpoint-url "$S3_ENDPOINT_URL" --only-show-errors
python src/spark/benchmark.py --runs 3 --notes "vscode-pyspark 4CPU/3.7Go"

# 6. Comparaison Spark / dbt
python src/spark/compare_gold.py \
  --dbt src/data/gold_dbt/facebook_decline.csv --tol 0.01
```

**Relance / reprise** : respecter les dépendances entre étapes. Supprimer le Job avant de relancer l'ingestion. En cas d'expiration des identifiants S3, renouveler les identifiants Onyxia puis relancer `create-config.sh`. Les paramètres Spark sont accessibles avec `--help`. Le script dbt regroupe les opérations validées séparément ; son exécution intégrale reste à confirmer.

**Vérification indépendante** : comparaison des résultats Spark avec StatCounter et recalcul des moyennes annuelles de Facebook en France (2015 et 2025) avec Python standard, sans écart avec dbt. Comparaison Spark/dbt réussie sur 237 territoires, avec une tolérance de 0,01 point.

**Résultats et preuves** : `src/data/gold/`, `src/data/gold_dbt/`, `src/logs/`, `src/benchmark/` et `evidence/`. Journal dbt : `src/dbt/execution_log.md`. Les tentatives de benchmark x100 n'ont pas fourni de mesures exploitables.