targetScope = 'subscription'

@minLength(3)
@maxLength(24)
@description('Environment name for pggql-tools Cosmos DB test.')
param environmentName string

@description('Azure region for the integration environment.')
param location string

@description('Microsoft Entra object ID granted Cosmos DB data-plane access.')
param developerPrincipalId string

@description('Public IPv4 address allowed through the Cosmos DB Network Security Perimeter.')
param developerIp string

var resourceGroupName = 'rg-pggqltools-${environmentName}'
var resourceTags = {
  'azd-env-name': environmentName
  purpose: 'pggql-tools-cosmos-integration'
  environment: 'development'
}

resource resourceGroup 'Microsoft.Resources/resourceGroups@2025-04-01' = {
  name: resourceGroupName
  location: location
  tags: resourceTags
}

module cosmosBase 'modules/cosmos.bicep' = {
  name: 'cosmos-base'
  scope: resourceGroup
  params: {
    accountName: 'pgt${uniqueString(subscription().subscriptionId, environmentName)}'
    location: location
    publicNetworkAccess: 'Disabled'
    tags: resourceTags
  }
}

module cosmosData 'modules/cosmos-data.bicep' = {
  name: 'cosmos-data'
  scope: resourceGroup
  params: {
    accountName: cosmosBase.outputs.accountName
    databaseName: 'pggqltools'
    developerPrincipalId: developerPrincipalId
  }
}

module networkPerimeter 'modules/network-perimeter.bicep' = {
  name: 'network-perimeter'
  scope: resourceGroup
  params: {
    accountId: cosmosBase.outputs.accountId
    developerIp: developerIp
    location: location
    perimeterName: 'nsp-pggqltools-${environmentName}'
    tags: resourceTags
  }
}

module cosmosPerimeter 'modules/cosmos.bicep' = {
  name: 'cosmos-perimeter'
  scope: resourceGroup
  dependsOn: [
    cosmosData
    networkPerimeter
  ]
  params: {
    accountName: cosmosBase.outputs.accountName
    location: location
    publicNetworkAccess: 'SecuredByPerimeter'
    tags: resourceTags
  }
}

output AZURE_RESOURCE_GROUP string = resourceGroup.name
output AZURE_COSMOS_ACCOUNT_NAME string = cosmosPerimeter.outputs.accountName
output PGGQL_COSMOS_TEST_ENDPOINT string = cosmosPerimeter.outputs.endpoint
output PGGQL_COSMOS_TEST_DATABASE string = cosmosData.outputs.databaseName
output PGGQL_COSMOS_TEST_VERTEX_CONTAINER string = cosmosData.outputs.vertexContainerName
output PGGQL_COSMOS_TEST_EDGE_CONTAINER string = cosmosData.outputs.edgeContainerName
output PGGQL_COSMOS_TEST_GREMLIN_CONTAINER string = cosmosData.outputs.gremlinContainerName
