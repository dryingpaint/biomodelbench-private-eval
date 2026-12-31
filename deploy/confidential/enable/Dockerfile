# Scope this entry point to the pool: no generic worker or implicit serial fallback.
# Built in the SAME trusted build, from the pinned full base and lockfile.
FROM bmb-enable-base:local
RUN python3 -B -c "from bmb_eval import enable_pool, enable_ledger, enable_pool_config, sealed_shards, sealed_stream; assert callable(enable_pool.main)"
LABEL "tee.launch_policy.allow_env_override"="PROVIDER_PROJECT_NUMBER,POOL,PROVIDER_ID,KEY,BUCKET,BMB_IDLE_EXIT_S,BMB_NODE_ID,BMB_SCORER_GENERATION,BMB_ENABLE_POOL,BMB_ENABLE_LANE"
CMD ["python3", "-B", "-m", "bmb_eval.enable_pool"]
