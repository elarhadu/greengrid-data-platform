-- Validate project counts and uniqueness.

SELECT
    COUNT(*) AS total_projects,
    COUNT(DISTINCT project_id) AS unique_projects
FROM greengrid.silver.repd_projects;


-- Review the retained duplicate project.

SELECT
    project_id,
    site_name,
    technology,
    capacity_mw,
    source_row_number
FROM greengrid.silver.repd_projects
WHERE project_id = '7679';


-- Summarise projects and known capacity by technology.

SELECT
    technology,
    COUNT(*) AS total_projects,
    COUNT(capacity_mw) AS projects_with_known_capacity,
    COUNT_IF(capacity_mw IS NULL) AS missing_capacity,
    ROUND(SUM(capacity_mw), 2) AS total_known_capacity_mw
FROM greengrid.silver.repd_projects
GROUP BY technology
ORDER BY total_known_capacity_mw DESC;