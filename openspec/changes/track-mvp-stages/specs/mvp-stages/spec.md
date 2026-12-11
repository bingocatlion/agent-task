## ADDED Requirements

### Requirement: Project stage ownership and progress
The SQLite Hub SHALL assign a stable project-local stage to an OpenSpec change and allow the owner to override a task.

#### Scenario: Reimport after assignment
- **WHEN** an owner imports a stage and then overrides one task
- **THEN** reimporting the checklist without a stage preserves both the default and the override

#### Scenario: Agent observes the project's delivery phase
- **WHEN** an agent claims the overridden task
- **THEN** the response includes the effective stage ID and name and project progress reports an in-progress task in that stage

#### Scenario: Legacy checklist
- **WHEN** an unassigned change or a prechecked checkbox is imported
- **THEN** legacy tasks remain unassigned unless explicitly assigned and a source checkbox alone does not count as a Hub review
