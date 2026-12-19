mock_provider "azurerm" {
  mock_data "azurerm_client_config" {
    defaults = {
      object_id = "11111111-1111-1111-1111-111111111111"
      tenant_id = "22222222-2222-2222-2222-222222222222"
    }
  }
}
mock_provider "azapi" {}
mock_provider "random" {}

variables {
  subscription_id   = "00000000-0000-0000-0000-000000000000"
  budget_start_date = "2026-12-01T00:00:00Z"
  alert_email       = "argus@example.com"
}

run "fresh_core" {
  command = plan

  assert {
    condition     = length(azurerm_container_app.ingestion) == 0 && length(module.foundry_llm) == 0
    error_message = "The first apply must work before an image and model quota are available."
  }

  assert {
    condition = (
      output.runtime_environment.ARGUS_COSMOS_DATABASE == "argus-graph" &&
      output.runtime_environment.ARGUS_COSMOS_GRAPH == "argus-graph-container" &&
      output.runtime_environment.ARGUS_EVENTHUB_NAME == "transactions" &&
      output.cosmos_partition_key_path == "/partitionKey"
    )
    error_message = "Terraform must export the names and partition key that the replay clients use."
  }
}

run "with_ingestion_and_reporting" {
  command = plan

  variables {
    ingestion_image_tag = "argus-audit"
    enable_foundry      = true
  }

  assert {
    condition = (
      azurerm_container_app.ingestion[0].name == "argus-ingestion" &&
      azurerm_container_app.ingestion[0].identity[0].type == "SystemAssigned, UserAssigned" &&
      output.runtime_environment.ARGUS_LLM_DEPLOYMENT == "gpt-5-mini-argus"
    )
    error_message = "The optional producer must have both managed identities and the reporting client must get its model deployment name."
  }
}
