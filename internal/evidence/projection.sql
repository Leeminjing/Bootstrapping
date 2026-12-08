WITH traces AS MATERIALIZED (
    SELECT t.* FROM evidence_traces t
    WHERE t.project_id=$1 AND (
        ($2='production_trace' AND t.experiment_id IS NULL AND t.trace_id=$3)
        OR ($2='experiment' AND t.experiment_id=$3)
        OR ($2='trial' AND t.experiment_id=$3 AND EXISTS (
            SELECT 1 FROM evidence_trials a WHERE a.project_id=t.project_id AND a.trace_id=t.trace_id AND a.trial_id=$4))
    )
), trials AS MATERIALIZED (
    SELECT a.*, t.item_id FROM evidence_trials a JOIN traces t USING (project_id,trace_id)
    WHERE $2<>'trial' OR a.trial_id=$4
)
SELECT 'trace' AS kind, t.trace_id AS record_id, '' AS parent_id,
       jsonb_build_object('trace_id',t.trace_id,'item_id',t.item_id,
           'revision_id',t.revision_id,'experiment_id',t.experiment_id,'name',t.name,
           'data',t.data,'created_at',t.created_at) AS payload
FROM traces t
UNION ALL
SELECT 'observation', jsonb_build_array(o.trace_id,o.observation_id)::text, o.trace_id,
       jsonb_build_object('observation_id',o.observation_id,
           'parent_observation_id',o.parent_observation_id,'kind',o.kind,'name',o.name,
           'start_time',o.start_time,'end_time',o.end_time,'data',o.data)
FROM evidence_observations o JOIN traces t USING (project_id,trace_id)
WHERE $2<>'trial' OR o.trial_id IS NULL OR o.trial_id=$4
UNION ALL
SELECT 'trial', a.trial_id, a.item_id,
       jsonb_build_object('trial_id',a.trial_id,'trace_id',a.trace_id,'sample',a.sample_no,
           'retry_of',a.retry_of,'status',a.status,'output',a.output,'error',nullif(a.failure,''),
           'started_at',root.start_time,'finished_at',root.end_time)
FROM trials a
JOIN evidence_observations root ON root.project_id=a.project_id AND root.trace_id=a.trace_id
    AND root.observation_id=a.trial_id AND root.trial_id=a.trial_id
UNION ALL
SELECT 'trial_score', s.score_id, s.trial_id,
       jsonb_build_object('score_id',s.score_id,'metric',s.metric,'value',s.value,'verifier_ref',s.verifier_ref)
FROM evidence_trial_scores s JOIN trials a USING (project_id,trial_id)
UNION ALL
SELECT 'artifact', jsonb_build_array(s.trial_id,s.artifact_key)::text, s.trial_id,
       jsonb_build_object('key',s.artifact_key,'content_type',s.content_type,'sha256',s.digest,'size',s.size_bytes)
FROM evidence_artifacts s JOIN trials a USING (project_id,trial_id)
UNION ALL
SELECT 'item', i.item_id, '',
       jsonb_build_object('item_id',i.item_id,'revision_id',t.revision_id,'trace_id',i.trace_id)
FROM evidence_experiment_items i JOIN traces t USING (project_id,trace_id)
WHERE $2='experiment'
UNION ALL
SELECT 'item_score', s.score_id, s.item_id,
       jsonb_build_object('score_id',s.score_id,'metric',s.metric,'value',s.value,'valid',s.valid,
           'planned',s.planned,'missing',s.planned-s.valid)
FROM evidence_experiment_item_scores s JOIN traces t USING (project_id,experiment_id,item_id)
WHERE $2='experiment'
UNION ALL
SELECT 'experiment', a.experiment_id, '',
       jsonb_build_object('plan_digest',a.plan_digest)
FROM evidence_experiment_analyses a
WHERE $2='experiment' AND a.project_id=$1 AND a.experiment_id=$3
