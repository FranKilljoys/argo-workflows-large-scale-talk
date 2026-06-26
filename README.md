# Argo Workflows — Large-Scale Job Orchestration on Kubernetes

**Cloud-native workflow engine for orchestrating parallel jobs on Kubernetes, with event-driven and GitOps capabilities.**

[![CNCF](https://img.shields.io/badge/CNCF-Graduated-0052cc)](https://www.cncf.io/projects/argo/)
[![Argo Workflows](https://img.shields.io/badge/Argo-Workflows-00d4ff)](https://argoproj.github.io/argo-workflows/)
[![Argo Events](https://img.shields.io/badge/Argo-Events-7c3aed)](https://argoproj.github.io/argo-events/)
[![Argo CD](https://img.shields.io/badge/Argo-CD-f97316)](https://argo-cd.readthedocs.io/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-326ce5)](https://kubernetes.io/)

---

## Table of Contents

- [Overview](#overview)
- [Tech Stack](#tech-stack)
- [Architecture](#architecture)
- [Repository Structure](#repository-structure)
- [Installation](#installation)
- [Workflows](#workflows)
  - [Conditional](#conditional)
  - [Parallel Steps](#parallel-steps)
  - [DAG (Directed Acyclic Graph)](#dag-directed-acyclic-graph)
- [Event-Driven with Argo Events](#event-driven-with-argo-events)
  - [Webhook](#webhook)
  - [Amazon SQS](#amazon-sqs)
- [Best Practices](#best-practices)
- [Resources](#resources)

---

## Overview

This repository provides a **full implementation of large-scale job orchestration** using **Argo Workflows**, the Kubernetes-native workflow engine. It includes **GitOps deployment** with **Argo CD**, **event-driven integration** with **Argo Events** (webhooks and Amazon SQS), and examples of **parallelism, conditionals, and DAGs**.

The project demonstrates how to model complex pipelines such as:

- **ETL pipelines** — Extract, transform, and load data from multiple sources
- **Machine Learning pipelines** — Preprocessing, training, evaluation, and deployment
- **Batch processing** — Parallel execution of thousands of containers
- **CI/CD** — Build, test, scan, deploy, and smoke tests
- **Event processing** — Receive, validate, process, and notify from webhooks or SQS

---

## Tech Stack

| Technology | Purpose |
|---|---|
| **Kubernetes** | Container orchestration platform |
| **Argo Workflows** | Kubernetes-native workflow engine (CNCF Graduated) |
| **Argo Events** | Event-driven framework for triggering workflows |
| **Argo CD** | GitOps continuous delivery |
| **Amazon SQS** | Message queue for async processing |
| **Webhooks** | HTTP triggers for real-time workflows |
| **Prometheus + Grafana** | Monitoring, metrics, and alerting |
| **Helm** | Kubernetes package manager |
| **GitOps** | Infrastructure as Code with automated sync |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  KUBERNETES CLUSTER                                              │
│                                                                   │
│  ┌──────────┐    ┌────────────────┐    ┌────────────────────┐    │
│  │ External  │───▶│  Argo Events   │───▶│  Workflow          │    │
│  │ Sources   │    │  EventSource   │    │  Controller        │    │
│  │ (SQS,     │    │  + Sensor      │    │  (CRDs + DAG)      │    │
│  │  Webhook, │    └────────────────┘    └────────┬───────────┘    │
│  │  Cron)    │                                    │               │
│  └──────────┘                                     ▼               │
│                                         ┌────────────────────┐    │
│                                         │  Workflow Pods     │    │
│                                         │  (Containers)      │    │
│                                         └────────────────────┘    │
│                                                                   │
│  ┌─────────────────────────────────────────────┐                  │
│  │  Argo CD / Server / Prometheus + Grafana     │                  │
│  └─────────────────────────────────────────────┘                  │
└─────────────────────────────────────────────────────────────────┘
```

Each workflow step runs as a **Docker container**. The Workflow Controller manages CRDs (`Workflow`, `WorkflowTemplate`) and resolves dependencies using DAG or step-based execution (sequential and parallel).

---

## Repository Structure

```
├── installation/
│   ├── argo-workflows.yaml          # Helm values for Argo Workflows
│   ├── argo-workflows-rbac.yaml     # RBAC for the workflow service account
│   ├── argo-events.yaml             # Helm values for Argo Events
│   └── eventbus.yaml                # EventBus for Argo Events
├── templates/
│   ├── conditional-workflow-template.yaml  # Workflow with conditional steps
│   ├── parallel-steps-template.yaml        # Workflow with parallel steps
│   └── parallel-dag-template.yaml          # Workflow with DAG dependencies
├── event-sources/
│   ├── webhook-event-source.yaml           # EventSource for HTTP webhook
│   └── sqs-event-source.yaml              # EventSource for Amazon SQS
├── sensors/
│   ├── webhook-sensor.yaml                # Sensor triggering workflows via webhook
│   └── sqs-sensor.yaml                    # Sensor triggering workflows via SQS
├── secrets/
│   └── aws-secret.yaml                    # AWS credentials template
├── sqs-workflow-template.yaml             # WorkflowTemplate for SQS-triggered jobs
└── README.md
```

---

## Installation

### 1. Deploy with Argo CD (GitOps)

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: bootstrap-argo-workflows
  namespace: argocd
spec:
  source:
    repoURL: https://github.com/<YOUR_USER>/argo-workflow-poc.git
    targetRevision: HEAD
    path: argo-workflows
  destination:
    server: https://kubernetes.default.svc
    namespace: argocd
  syncPolicy:
    automated:
      prune: true
      selfHeal: true
```

### 2. Install with Helm

```bash
# Argo Workflows
helm repo add argo https://argoproj.github.io/argo-helm
helm upgrade --install argo-workflows argo/argo-workflows \
  -n argocd --values installation/argo-workflows.yaml

# Argo Events
helm upgrade --install argo-events argo/argo-events \
  -n argocd --values installation/argo-events.yaml
```

---

## Workflows

### Conditional

Executes steps based on an input parameter value using `when` clauses with `{{workflow.parameters.<param>}}`.

```yaml
steps:
  - - name: step-a
      template: order-template
  - - name: step-b
      template: order-template
      when: "{{workflow.parameters.action}} == 'runb'"
  - - name: step-c
      template: order-template
      when: "{{workflow.parameters.action}} == 'runc'"
```

**File:** `templates/conditional-workflow-template.yaml`

### Parallel Steps

Runs multiple tasks simultaneously using the `steps` syntax (list of lists). Tasks in the same sub-list run in parallel; the next block waits for all to complete.

```yaml
steps:
  - - name: task-a
      template: process
    - name: task-b
      template: process
  - - name: task-c
      template: aggregate
```

**File:** `templates/parallel-steps-template.yaml`

### DAG (Directed Acyclic Graph)

Defines explicit task dependencies. Tasks with no dependencies run in parallel automatically.

```yaml
dag:
  tasks:
    - name: extract-a
      template: extract-data
    - name: extract-b
      template: extract-data
    - name: extract-c
      template: extract-data
    - name: transform
      dependencies: [extract-a, extract-b, extract-c]
      template: transform
    - name: load
      dependencies: [transform]
      template: load-data
```

**File:** `templates/parallel-dag-template.yaml`

---

## Event-Driven with Argo Events

### Webhook

The **EventSource** exposes an HTTP POST endpoint. The **Sensor** receives the payload, evaluates conditions, and triggers a **Workflow** by injecting event data as parameters.

```bash
curl -X POST -H "Content-Type: application/json" \
  -d '{"action": "runb"}' \
  http://<webhook-event-source>:12000/
```

**Files:** `event-sources/webhook-event-source.yaml`, `sensors/webhook-sensor.yaml`

### Amazon SQS

The **EventSource** continuously polls an SQS queue. Each message is transformed into an event, and the **Sensor** converts it into a workflow execution.

**Flow:** SQS → EventSource → Sensor → Submit Workflow → Pods

**Files:** `event-sources/sqs-event-source.yaml`, `sensors/sqs-sensor.yaml`, `sqs-workflow-template.yaml`, `secrets/aws-secret.yaml`

---

## Best Practices

| Practice | Description |
|---|---|
| **Reusable WorkflowTemplates** | Define generic templates instead of duplicating logic |
| **Parameterization** | Use `parameters` for dynamic inputs from events, webhooks, or CLI |
| **Separation of concerns** | EventSource + Sensor decouple the "when" from the "what" |
| **Secret management** | Use Sealed Secrets or External Secrets Operator. Never hardcode credentials |
| **Resource control** | `parallelism`, `podGC`, and `ttlStrategy` for automatic cleanup |
| **Retry with backoff** | `retryStrategy` with exponential backoff for fault tolerance |
| **GitOps** | Version all manifests in Git and sync with Argo CD |
| **Observability** | Argo UI + Prometheus/Grafana metrics + notifications (Slack, email) |

---

## Resources

- [Argo Workflows Documentation](https://argoproj.github.io/argo-workflows/)
- [Argo CD Documentation](https://argo-cd.readthedocs.io/)
- [Argo Events Documentation](https://argoproj.github.io/argo-events/)
- [CNCF Argo Project](https://www.cncf.io/projects/argo/)
- [Kubernetes Documentation](https://kubernetes.io/docs/)
