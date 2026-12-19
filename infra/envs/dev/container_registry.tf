resource "azurerm_container_registry" "this" {
  name                = "acrargusdev${random_string.suffix.result}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  sku                 = "Basic"
  admin_enabled       = false

  tags = local.common_tags
}

# Grant image pull before Container Apps validates the private image.
resource "azurerm_user_assigned_identity" "registry_pull" {
  name                = "argus-${var.tier}-registry-pull"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location

  tags = local.common_tags
}

resource "azurerm_role_assignment" "app_acr_pull" {
  scope                            = azurerm_container_registry.this.id
  role_definition_name             = "AcrPull"
  principal_id                     = azurerm_user_assigned_identity.registry_pull.principal_id
  skip_service_principal_aad_check = true
}

output "container_registry_name" {
  value = azurerm_container_registry.this.name
}

output "container_registry_login_server" {
  value = azurerm_container_registry.this.login_server
}
