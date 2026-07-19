# =============================================================================
# Azure CDC Streaming Pipeline — Infrastructure
#
# Provisions:
#   - Resource group
#   - Event Hub namespace + "cdc-events" hub (source of change events)
#   - ADLS Gen2 storage account (Delta tables + streaming checkpoints)
#   - Databricks workspace
#   - Log Analytics workspace + metric alert on processing lag
#
# Usage:
#   terraform init
#   terraform apply -var="alert_email=you@example.com"
# =============================================================================

terraform {
  required_version = ">= 1.5"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.100"
    }
  }
}

provider "azurerm" {
  features {}
}

# ------------------------------------------------------------------- variables

variable "location" {
  description = "Azure region"
  type        = string
  default     = "westeurope"
}

variable "prefix" {
  description = "Name prefix for all resources (lowercase, alphanumeric)"
  type        = string
  default     = "cdcstream"
}

variable "alert_email" {
  description = "Email address that receives lag alerts"
  type        = string
}

# --------------------------------------------------------------- resource group

resource "azurerm_resource_group" "main" {
  name     = "${var.prefix}-rg"
  location = var.location
}

# ------------------------------------------------------------------- event hub

resource "azurerm_eventhub_namespace" "main" {
  name                = "${var.prefix}-ehns"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "Standard"        # Standard needed for consumer groups + capture
  capacity            = 1                 # 1 TU is plenty for the simulator (~100s of events/s)
  auto_inflate_enabled     = true
  maximum_throughput_units = 4
}

resource "azurerm_eventhub" "cdc" {
  name                = "cdc-events"
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
  partition_count     = 4                 # parallelism ceiling for Spark readers
  message_retention   = 1                 # days; raise to 7 if you want replay headroom
}

# Consumer group dedicated to the Databricks streaming job — never share $Default
resource "azurerm_eventhub_consumer_group" "databricks" {
  name                = "databricks-streaming"
  eventhub_name       = azurerm_eventhub.cdc.name
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
}

# Send-only key for the producer; listen-only key for Databricks (least privilege)
resource "azurerm_eventhub_authorization_rule" "producer" {
  name                = "producer-send"
  eventhub_name       = azurerm_eventhub.cdc.name
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
  send                = true
  listen              = false
  manage              = false
}

resource "azurerm_eventhub_authorization_rule" "consumer" {
  name                = "databricks-listen"
  eventhub_name       = azurerm_eventhub.cdc.name
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
  send                = false
  listen              = true
  manage              = false
}

# ------------------------------------------------------------------ ADLS Gen2

resource "azurerm_storage_account" "lake" {
  name                     = "${var.prefix}lake"      # must be globally unique
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  is_hns_enabled           = true                     # hierarchical namespace = ADLS Gen2
}

resource "azurerm_storage_container" "delta" {
  name                  = "delta"
  storage_account_name  = azurerm_storage_account.lake.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "checkpoints" {
  name                  = "checkpoints"
  storage_account_name  = azurerm_storage_account.lake.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "quarantine" {
  name                  = "quarantine"                # schema-invalid events land here
  storage_account_name  = azurerm_storage_account.lake.name
  container_access_type = "private"
}

# ------------------------------------------------------------------ Databricks

resource "azurerm_databricks_workspace" "main" {
  name                = "${var.prefix}-dbw"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "premium"                     # premium for cluster policies / SCIM
}

# ------------------------------------------------- monitoring & lag alerting
#
# The Databricks notebook (monitor_stream_health.py) pushes a custom metric
# "cdc_processing_lag_seconds" to Application Insights. The alert below fires
# when that lag exceeds 300 seconds (5 minutes).

resource "azurerm_log_analytics_workspace" "main" {
  name                = "${var.prefix}-law"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "PerGB2018"
  retention_in_days   = 30
}

resource "azurerm_application_insights" "main" {
  name                = "${var.prefix}-appi"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  workspace_id        = azurerm_log_analytics_workspace.main.id
  application_type    = "other"
}

resource "azurerm_monitor_action_group" "oncall" {
  name                = "${var.prefix}-oncall"
  resource_group_name = azurerm_resource_group.main.name
  short_name          = "cdconcall"

  email_receiver {
    name          = "primary"
    email_address = var.alert_email
  }
}

resource "azurerm_monitor_metric_alert" "processing_lag" {
  name                = "${var.prefix}-lag-over-5min"
  resource_group_name = azurerm_resource_group.main.name
  scopes              = [azurerm_application_insights.main.id]
  description         = "CDC streaming processing lag exceeded 5 minutes"
  severity            = 2
  frequency           = "PT1M"
  window_size         = "PT5M"

  criteria {
    metric_namespace = "Azure.ApplicationInsights"
    metric_name      = "cdc_processing_lag_seconds"   # custom metric from Databricks
    aggregation      = "Maximum"
    operator         = "GreaterThan"
    threshold        = 300
  }

  action {
    action_group_id = azurerm_monitor_action_group.oncall.id
  }
}

# --------------------------------------------------------------------- outputs

output "eventhub_producer_connection_string" {
  value     = azurerm_eventhub_authorization_rule.producer.primary_connection_string
  sensitive = true
}

output "eventhub_consumer_connection_string" {
  value     = azurerm_eventhub_authorization_rule.consumer.primary_connection_string
  sensitive = true
}

output "storage_account_name" {
  value = azurerm_storage_account.lake.name
}

output "appinsights_connection_string" {
  value     = azurerm_application_insights.main.connection_string
  sensitive = true
}

output "databricks_workspace_url" {
  value = azurerm_databricks_workspace.main.workspace_url
}
