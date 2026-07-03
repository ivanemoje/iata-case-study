SHELL := /bin/bash
.DEFAULT_GOAL := help

REGION ?= eu-central-1
TF_DIR := terraform/environments/dev

.PHONY: configure init fmt validate plan apply destroy test test-python env

configure: ## Create terraform.tfvars from the example when it does not exist
	@test -f $(TF_DIR)/terraform.tfvars || cp $(TF_DIR)/terraform.tfvars.example $(TF_DIR)/terraform.tfvars
	@echo "Edit $(TF_DIR)/terraform.tfvars and set notification_email."

init: ## Initialize Terraform
	terraform -chdir=$(TF_DIR) init -upgrade

fmt: ## Format Terraform
	terraform -chdir=$(TF_DIR) fmt -recursive

validate: ## Validate Terraform
	terraform -chdir=$(TF_DIR) validate

plan: ## Create a Terraform plan
	terraform -chdir=$(TF_DIR) plan

apply: ## Deploy the stack
	terraform -chdir=$(TF_DIR) apply

destroy: ## Destroy the stack using the correct state directory
	terraform -chdir=$(TF_DIR) destroy

test: test-python ## Run repository tests

test-python:
	python3 -m pytest -q

env: ## Print exports from Terraform outputs. Usage: source <(make env)
	@echo "export AWS_DEFAULT_REGION=$(REGION)"
	@echo "export BUCKET_NAME=$$(terraform -chdir=$(TF_DIR) output -raw data_bucket_name)"
	@echo "export GLUE_DATABASE=$$(terraform -chdir=$(TF_DIR) output -raw glue_database)"
	@echo "export ATHENA_WORKGROUP=$$(terraform -chdir=$(TF_DIR) output -raw athena_workgroup)"
	@echo "export LAMBDA_ACQUIRE=$$(terraform -chdir=$(TF_DIR) output -raw lambda_acquire_name)"
	@echo "export LANDING_TO_MSK_JOB=$$(terraform -chdir=$(TF_DIR) output -raw landing_to_msk_job_name)"
	@echo "export MSK_TO_BRONZE_JOB=$$(terraform -chdir=$(TF_DIR) output -raw msk_to_bronze_job_name)"
	@echo "export BRONZE_TO_SILVER_JOB=$$(terraform -chdir=$(TF_DIR) output -raw bronze_to_silver_job_name)"
	@echo "export PIPELINE_STATE_TABLE=$$(terraform -chdir=$(TF_DIR) output -raw processed_files_table_name)"
	@echo "export KAFKA_TOPIC=$$(terraform -chdir=$(TF_DIR) output -raw msk_topic_name)"

.PHONY: start-streaming stop-streaming streaming-status acquire watch-producer watch-silver logs-acquire logs-producer logs-streaming logs-silver ledger-list ledger-clear reset-tables

start-streaming: ## Start the continuously running MSK-to-bronze Glue job
	@test -n "$$MSK_TO_BRONZE_JOB" || (echo "Run: source <(make env)" && exit 1)
	@RUNNING=$$(aws glue get-job-runs --job-name $$MSK_TO_BRONZE_JOB --region $(REGION) --query 'JobRuns[?JobRunState==`RUNNING` || JobRunState==`STARTING`].Id | [0]' --output text); \
	if [ "$$RUNNING" != "None" ] && [ -n "$$RUNNING" ]; then \
		echo "Streaming job is already active: $$RUNNING"; \
	else \
		aws glue start-job-run --job-name $$MSK_TO_BRONZE_JOB --region $(REGION) --query JobRunId --output text; \
	fi

stop-streaming: ## Stop active MSK-to-bronze runs to stop Glue streaming charges
	@test -n "$$MSK_TO_BRONZE_JOB" || (echo "Run: source <(make env)" && exit 1)
	@RUN_IDS=$$(aws glue get-job-runs --job-name $$MSK_TO_BRONZE_JOB --region $(REGION) --query 'JobRuns[?JobRunState==`RUNNING` || JobRunState==`STARTING`].Id' --output text); \
	if [ -z "$$RUN_IDS" ]; then echo "No active streaming run."; else \
		aws glue batch-stop-job-run --job-name $$MSK_TO_BRONZE_JOB --job-run-ids $$RUN_IDS --region $(REGION); \
	fi

streaming-status: ## Show recent streaming job runs
	aws glue get-job-runs --job-name $$MSK_TO_BRONZE_JOB --region $(REGION) --max-results 5 --query 'JobRuns[].{Id:Id,State:JobRunState,Started:StartedOn,Error:ErrorMessage}' --output table

acquire: ## Invoke acquisition: archive ZIP and land extracted CSV
	@test -n "$$LAMBDA_ACQUIRE" || (echo "Run: source <(make env)" && exit 1)
	aws lambda invoke --function-name $$LAMBDA_ACQUIRE --region $(REGION) --payload '{}' --cli-binary-format raw-in-base64-out /tmp/iata-acquire.json >/dev/null
	@cat /tmp/iata-acquire.json; echo

watch-producer: ## Watch the most recent landing-to-MSK producer run
	@RUN_ID=$$(aws glue get-job-runs --job-name $$LANDING_TO_MSK_JOB --region $(REGION) --query 'JobRuns[0].Id' --output text); \
	watch -n 15 "aws glue get-job-run --job-name $$LANDING_TO_MSK_JOB --run-id $$RUN_ID --region $(REGION) --query 'JobRun.{State:JobRunState,Error:ErrorMessage}'"

watch-silver: ## Watch the most recent bronze-to-silver run
	@RUN_ID=$$(aws glue get-job-runs --job-name $$BRONZE_TO_SILVER_JOB --region $(REGION) --query 'JobRuns[0].Id' --output text); \
	watch -n 15 "aws glue get-job-run --job-name $$BRONZE_TO_SILVER_JOB --run-id $$RUN_ID --region $(REGION) --query 'JobRun.{State:JobRunState,Error:ErrorMessage}'"

logs-acquire: ## Tail acquisition Lambda logs
	aws logs tail /aws/lambda/$$LAMBDA_ACQUIRE --follow --region $(REGION)

logs-producer: ## Tail landing-to-MSK Glue logs
	aws logs tail /aws-glue/jobs/output --follow --region $(REGION) --filter-pattern "$$LANDING_TO_MSK_JOB"

logs-streaming: ## Tail MSK-to-bronze Glue logs
	aws logs tail /aws-glue/jobs/output --follow --region $(REGION) --filter-pattern "$$MSK_TO_BRONZE_JOB"

logs-silver: ## Tail bronze-to-silver Glue logs
	aws logs tail /aws-glue/jobs/output --follow --region $(REGION) --filter-pattern "$$BRONZE_TO_SILVER_JOB"

ledger-list: ## List file states and the silver watermark
	aws dynamodb scan --table-name $$PIPELINE_STATE_TABLE --region $(REGION) --output table

ledger-clear: ## Clear state records; use only for test replay
	@read -p "Delete every pipeline state record? [y/N] " answer; \
	if [ "$$answer" = "y" ]; then \
		aws dynamodb scan --table-name $$PIPELINE_STATE_TABLE --region $(REGION) --projection-expression checksum_sha256 --query 'Items[].checksum_sha256.S' --output text | tr '\t' '\n' | while read -r key; do \
			[ -n "$$key" ] && aws dynamodb delete-item --table-name $$PIPELINE_STATE_TABLE --region $(REGION) --key "{\"checksum_sha256\":{\"S\":\"$$key\"}}" >/dev/null; \
		done; \
	fi

reset-tables: ## Delete bronze/silver/quarantine tables and data; preserves Kafka and archive
	-aws glue delete-table --database-name $$GLUE_DATABASE --name sales_bronze --region $(REGION)
	-aws glue delete-table --database-name $$GLUE_DATABASE --name sales_silver --region $(REGION)
	-aws glue delete-table --database-name $$GLUE_DATABASE --name sales_quarantine --region $(REGION)
	-aws s3 rm s3://$$BUCKET_NAME/bronze/ --recursive --region $(REGION)
	-aws s3 rm s3://$$BUCKET_NAME/silver/ --recursive --region $(REGION)
	-aws s3 rm s3://$$BUCKET_NAME/quarantine/ --recursive --region $(REGION)
	-aws s3 rm s3://$$BUCKET_NAME/checkpoints/msk-to-bronze/ --recursive --region $(REGION)

.PHONY: help
help: ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'
