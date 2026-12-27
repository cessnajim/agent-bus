-- Agent graph learning queries (SQLite in-memory backend, built on the fly from events/*.jsonl).
-- Run any of these by name with:
--   $AGENT_BUS_ROOT/bin/graphq.py <name> [--param key=value] [--json]
-- Block format: "-- name:", "-- desc:", optional "-- params: k=v, k=v", optional "-- engine: python"
-- (for queries deduplicated against bin/chase.py or bin/buscov.py), then one SQL statement ending in ";".
-- Notes: "applied" means the Application has an fte.submit or fte.reject event. bus.test events are excluded everywhere.

-- name: conversion_by_role
-- desc: Apply outcome by role level (VP / Head / Sr Director / Director / Manager / Other)
WITH leveled AS (
  SELECT ap.status,
         CASE
           WHEN lower(coalesce(j.role, '')) LIKE '%chief%' OR lower(coalesce(j.role, '')) REGEXP '\bcto\b' THEN 'C-level'
           WHEN lower(coalesce(j.role, '')) LIKE '%vice president%' OR lower(coalesce(j.role, '')) REGEXP '\b(s?vp)\b' THEN 'VP'
           WHEN lower(coalesce(j.role, '')) LIKE '%head of%' OR lower(coalesce(j.role, '')) LIKE 'head%' THEN 'Head of'
           WHEN lower(coalesce(j.role, '')) REGEXP '\b(senior|sr\.?) director\b' THEN 'Senior Director'
           WHEN lower(coalesce(j.role, '')) LIKE '%director%' THEN 'Director'
           WHEN lower(coalesce(j.role, '')) LIKE '%manager%' THEN 'Manager'
           ELSE 'Other'
         END AS level
  FROM applications ap
  JOIN subjects j ON j.label = 'Job' AND j.uid = ap.job_uid
  WHERE ap.status IN ('submitted', 'rejected')
)
SELECT level,
       count(*) AS applied,
       sum(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END) AS rejected,
       sum(CASE WHEN status = 'submitted' THEN 1 ELSE 0 END) AS open_no_answer,
       round(100.0 * sum(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END) / count(*), 0) AS reject_pct
FROM leveled
GROUP BY level
ORDER BY applied DESC;

-- name: conversion_by_focus
-- desc: Apply outcome by role focus (AI/ML/data vs platform/cloud vs general eng)
WITH focused AS (
  SELECT ap.status,
         CASE
           WHEN lower(coalesce(j.role, '')) REGEXP '\b(ai|ml|machine learning|genai|agentic|llm)\b' THEN 'AI/ML'
           WHEN lower(coalesce(j.role, '')) REGEXP '\b(data|analytics)\b' THEN 'Data'
           WHEN lower(coalesce(j.role, '')) REGEXP '\b(platform|cloud|infrastructure|devops|sre)\b' THEN 'Platform/Cloud'
           ELSE 'General engineering'
         END AS focus
  FROM applications ap
  JOIN subjects j ON j.label = 'Job' AND j.uid = ap.job_uid
  WHERE ap.status IN ('submitted', 'rejected')
)
SELECT focus,
       count(*) AS applied,
       sum(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END) AS rejected,
       sum(CASE WHEN status = 'submitted' THEN 1 ELSE 0 END) AS open_no_answer
FROM focused
GROUP BY focus
ORDER BY applied DESC;

-- name: conversion_by_company
-- desc: Companies with the most applications and how they answered
-- params: limit=20
SELECT j.company AS company,
       count(*) AS applied,
       sum(CASE WHEN ap.status = 'rejected' THEN 1 ELSE 0 END) AS rejected,
       sum(CASE WHEN ap.status = 'submitted' THEN 1 ELSE 0 END) AS open_no_answer
FROM applications ap
JOIN subjects j ON j.label = 'Job' AND j.uid = ap.job_uid
WHERE ap.status IN ('submitted', 'rejected')
  AND j.company IS NOT NULL
GROUP BY j.company
ORDER BY applied DESC, rejected DESC
LIMIT :limit;

-- name: conversion_by_cv
-- desc: Apply outcome by CV variant (only submits that logged refs.cv_variant)
SELECT coalesce(cv.name, '(not logged)') AS cv_variant,
       count(*) AS applied,
       sum(CASE WHEN ap.status = 'rejected' THEN 1 ELSE 0 END) AS rejected,
       sum(CASE WHEN ap.status = 'submitted' THEN 1 ELSE 0 END) AS open_no_answer
FROM applications ap
LEFT JOIN application_cv_versions cv ON cv.app_uid = ap.uid
WHERE ap.status IN ('submitted', 'rejected')
GROUP BY 1
ORDER BY applied DESC;

-- name: conversion_by_ats
-- desc: Apply outcome by ATS (ashby, greenhouse, workday, lever...)
SELECT coalesce(lower(ap.ats), '(not logged)') AS ats,
       count(*) AS applied,
       sum(CASE WHEN ap.status = 'rejected' THEN 1 ELSE 0 END) AS rejected
FROM applications ap
WHERE ap.status IN ('submitted', 'rejected')
GROUP BY 1
ORDER BY applied DESC;

-- name: reject_reasons
-- desc: Rejection types and average days from submit to the bus logging the reject
SELECT rr.reason AS reject_type,
       count(*) AS n,
       round(avg(CASE WHEN ap.submitted_epoch IS NOT NULL THEN (ap.rejected_epoch - ap.submitted_epoch) / 86400.0 END), 1) AS avg_days_to_reject
FROM applications ap
JOIN application_reject_reasons rr ON rr.app_uid = ap.uid
GROUP BY rr.reason
ORDER BY n DESC;

-- name: park_reasons
-- desc: Why packets park instead of submitting (latest park per application)
SELECT pr.reason AS reason,
       count(DISTINCT ap.uid) AS applications,
       sum(CASE WHEN ap.status IN ('submitted', 'rejected') THEN 1 ELSE 0 END) AS later_submitted
FROM applications ap
JOIN application_park_reasons pr ON pr.app_uid = ap.uid
GROUP BY pr.reason
ORDER BY applications DESC;

-- name: critic_by_lane
-- desc: Writing Critic passes by lane and ISO week
SELECT coalesce(cr.lane, '(none)') AS lane,
       iso_week(e.epoch) AS iso_week,
       count(*) AS passes
FROM critic_reviews cr
JOIN events e ON e.uid = cr.event_uid
GROUP BY 1, 2
ORDER BY iso_week DESC, passes DESC;

-- name: critic_rework
-- desc: Jobs/assets that needed 2+ Critic passes (rework proxy; the bus has no critic.fail topic)
SELECT coalesce(s.company, '') AS company,
       substr(coalesce(s.role, s.name, s.uid), 1, 70) AS subject,
       count(cr.uid) AS passes
FROM critic_reviews cr
JOIN subjects s ON s.label = cr.subject_label AND s.uid = cr.subject_uid
GROUP BY s.label, s.uid
HAVING passes > 1
ORDER BY passes DESC
LIMIT 20;

-- name: critic_pass_not_submitted
-- desc: FTE jobs with a Critic PASS but no submit, reject, park or closed do-not-submit on the bus (lost packets; deduplicated with bin/chase.py)
-- engine: python
SELECT 1;

-- name: critic_to_submit_hours
-- desc: Hours from last Critic PASS to submit, by company (handoff speed)
-- params: limit=15
WITH last_pass AS (
  SELECT ap.uid AS app_uid,
         j.company AS company,
         ap.submitted_epoch AS submitted_epoch,
         max(cr.epoch) AS pass_epoch
  FROM critic_reviews cr
  JOIN subjects j ON j.label = 'Job' AND j.uid = cr.subject_uid AND cr.subject_label = 'Job'
  JOIN applications ap ON ap.job_uid = j.uid
  WHERE ap.submitted_epoch IS NOT NULL AND cr.epoch <= ap.submitted_epoch
  GROUP BY ap.uid, j.uid
)
SELECT company,
       round((submitted_epoch - pass_epoch) / 3600.0, 1) AS hours_pass_to_submit
FROM last_pass
WHERE company IS NOT NULL
ORDER BY hours_pass_to_submit DESC
LIMIT :limit;

-- name: stalls
-- desc: Work items with no follow-up event on the same subject for N hours (deduplicated with bin/chase.py)
-- params: hours=48, limit=25
-- engine: python
SELECT 1;

-- name: asks_waiting_on_jim
-- desc: Open asks in the Jim asks queue snapshot, oldest first
SELECT k.agent AS agent,
       k.urgent AS urgent,
       CAST((now_epoch() - k.epoch) / 86400 AS INTEGER) AS days_waiting,
       substr(k.ask, 1, 90) AS ask
FROM asks k
WHERE k.waiting_on_jim = 1
ORDER BY days_waiting DESC;

-- name: agents_silent
-- desc: Agents with no real bus event for longer than their catalog silent_days (or --param days=N); deduplicated with bin/buscov.py
-- params: days=0
-- engine: python
SELECT 1;

-- name: topic_coverage
-- desc: Every topic: real event count, last day, allowed publishers, subscriber count (connectivity audit)
SELECT t.name AS topic,
       coalesce(t.in_catalog, 0) AS in_catalog,
       coalesce(ev.events, 0) AS events,
       ev.last_day AS last_day,
       coalesce(pub.publishers, '[]') AS publishers,
       coalesce(sub.subscribers, 0) AS subscribers
FROM topics t
LEFT JOIN (
  SELECT topic, count(*) AS events, max(day) AS last_day
  FROM events
  WHERE test = 0
  GROUP BY topic
) ev ON ev.topic = t.name
LEFT JOIN (
  SELECT topic, json_group_array(agent) AS publishers
  FROM (SELECT topic, agent FROM topic_publishers ORDER BY agent)
  GROUP BY topic
) pub ON pub.topic = t.name
LEFT JOIN (
  SELECT topic, count(*) AS subscribers
  FROM topic_subscribers
  GROUP BY topic
) sub ON sub.topic = t.name
ORDER BY events ASC, topic;

-- name: publisher_gaps
-- desc: Agents the catalog lets publish a topic who have never published it (Admin excluded)
SELECT tp.agent AS agent,
       json_group_array(tp.topic) AS never_published
FROM (
  SELECT tp.agent, tp.topic
  FROM topic_publishers tp
  JOIN agents a ON a.name = tp.agent
  WHERE a.kind = 'agent'
    AND a.name <> 'Admin'
    AND NOT EXISTS (
      SELECT 1 FROM events e
      WHERE e.actor = a.name AND e.topic = tp.topic AND e.test = 0
    )
  ORDER BY tp.agent, tp.topic
) tp
GROUP BY tp.agent
ORDER BY tp.agent;

-- name: handoffs
-- desc: Who picks up whose work next on the same subject, and how long it takes (bottlenecks)
SELECT e1.actor AS from_agent,
       e1.topic AS from_topic,
       e2.actor AS to_agent,
       e2.topic AS to_topic,
       count(*) AS n,
       round(avg((e2.epoch - e1.epoch) / 3600.0), 1) AS avg_hours
FROM events e1
JOIN events e2 ON e2.uid = e1.next_uid
WHERE e1.actor <> e2.actor
GROUP BY e1.actor, e1.topic, e2.actor, e2.topic
ORDER BY n DESC
LIMIT 20;

-- name: daily_submits
-- desc: FTE submits per bus day, last N days
-- params: days=14
SELECT day,
       count(*) AS submits
FROM events
WHERE topic = 'fte.submit'
  AND epoch > now_epoch() - :days * 86400
GROUP BY day
ORDER BY day DESC;

-- name: expenses_by_vendor
-- desc: Logged business expenses by entity and vendor
SELECT entity,
       vendor,
       count(*) AS receipts,
       round(sum(CAST(amount AS REAL)), 2) AS total
FROM subjects
WHERE label = 'Expense'
  AND vendor IS NOT NULL
  AND entity IS NOT NULL
GROUP BY entity, vendor
ORDER BY total DESC;

-- name: graph_counts
-- desc: Node counts by label (health check)
SELECT label, n FROM (
  SELECT label, count(*) AS n FROM subjects GROUP BY label
  UNION ALL SELECT 'Agent', count(*) FROM agents
  UNION ALL SELECT 'Application', count(*) FROM applications
  UNION ALL SELECT 'Ask', count(*) FROM asks
  UNION ALL SELECT 'CVVersion', count(*) FROM cv_versions
  UNION ALL SELECT 'Company', count(*) FROM companies
  UNION ALL SELECT 'CriticReview', count(*) FROM critic_reviews
  UNION ALL SELECT 'Day', count(*) FROM days
  UNION ALL SELECT 'Entity', count(*) FROM entities
  UNION ALL SELECT 'Event', count(*) FROM events
  UNION ALL SELECT 'ParkReason', count(*) FROM park_reasons
  UNION ALL SELECT 'RejectReason', count(*) FROM reject_reasons
  UNION ALL SELECT 'Topic', count(*) FROM topics
  UNION ALL SELECT 'Vendor', count(*) FROM vendors
)
WHERE n > 0
ORDER BY label;
