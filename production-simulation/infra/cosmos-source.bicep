@description('Globally unique Cosmos DB account name.')
param accountName string

@description('Azure region for the Cosmos DB account.')
param location string

@description('Provision the disposable West US 3 replica for the regional drill.')
param geoDrill bool = false

@allowed([
  'Serverless'
  'Provisioned'
])
@description('Cosmos DB capacity mode: Serverless or Provisioned (Autoscale).')
param capacityMode string = 'Provisioned'

@minValue(1000)
@maxValue(1000000)
@description('Max autoscale RU/s per container when capacityMode == Provisioned.')
param maxAutoscaleThroughput int = 40000

@description('Cosmos DB NoSQL database name for Supply-Chain simulation.')
param databaseName string = 'sim_cosmos_db'

@allowed([
  'Disabled'
  'SecuredByPerimeter'
  'Enabled'
])
@description('Public network access setting.')
param publicNetworkAccess string = 'Disabled'

@description('Whether to deploy child database, containers, and SQL role assignments.')
param deployChildren bool = true

@description('Principal ID of source-vm SystemAssigned managed identity for Cosmos DB Data Contributor RBAC.')
param sourceVmPrincipalId string = ''

@description('Optional operator Principal ID for Cosmos DB Data Contributor RBAC.')
param operatorPrincipalId string = ''

@description('Resource tags applied to the Cosmos DB account.')
param tags object

var nosqlContainerName = 'nosql_graph'
var gremlinContainerName = 'gremlin_graph'
var partitionKeyPath = '/partitionKey'
var dataContributorRoleDefId = '${cosmosAccount.id}/sqlRoleDefinitions/00000000-0000-0000-0000-000000000002'

var containerOptions = capacityMode == 'Provisioned'
  ? {
      autoscaleSettings: {
        maxThroughput: max(1000, maxAutoscaleThroughput)
      }
    }
  : {}

resource cosmosAccount 'Microsoft.DocumentDB/databaseAccounts@2025-04-15' = {
  name: accountName
  location: location
  tags: tags
  kind: 'GlobalDocumentDB'
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    databaseAccountOfferType: 'Standard'
    disableLocalAuth: true
    publicNetworkAccess: publicNetworkAccess
    minimalTlsVersion: 'Tls12'
    consistencyPolicy: {
      defaultConsistencyLevel: 'Session'
    }
    capabilities: capacityMode == 'Serverless'
      ? [
          {
            name: 'EnableServerless'
          }
        ]
      : []
    enableAutomaticFailover: false
    enableMultipleWriteLocations: false
    enableFreeTier: false
    locations: concat([
      {
        locationName: location
        failoverPriority: 0
        isZoneRedundant: false
      }
    ], geoDrill ? [
      {
        locationName: 'westus3'
        failoverPriority: 1
        isZoneRedundant: false
      }
    ] : [])
  }
}

resource sqlDb 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases@2024-11-15' = if (deployChildren) {
  parent: cosmosAccount
  name: databaseName
  properties: {
    resource: {
      id: databaseName
    }
  }
}

resource nosqlContainer 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-11-15' = if (deployChildren) {
  parent: sqlDb
  name: nosqlContainerName
  properties: {
    resource: {
      id: nosqlContainerName
      partitionKey: {
        paths: [
          partitionKeyPath
        ]
        kind: 'Hash'
      }
      indexingPolicy: {
        indexingMode: 'consistent'
        automatic: true
        includedPaths: [
          {
            path: '/kind/?'
          }
          {
            path: '/label/?'
          }
        ]
        excludedPaths: [
          {
            path: '/*'
          }
          {
            path: '/"_etag"/?'
          }
        ]
      }
    }
    options: containerOptions
  }
}

resource gremlinContainer 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-11-15' = if (deployChildren) {
  parent: sqlDb
  name: gremlinContainerName
  properties: {
    resource: {
      id: gremlinContainerName
      partitionKey: {
        paths: [
          partitionKeyPath
        ]
        kind: 'Hash'
      }
      indexingPolicy: {
        indexingMode: 'consistent'
        automatic: true
        includedPaths: [
          {
            path: '/_isEdge/?'
          }
        ]
        excludedPaths: [
          {
            path: '/*'
          }
          {
            path: '/"_etag"/?'
          }
        ]
      }
    }
    options: containerOptions
  }
}

resource sourceVmRoleAssignment 'Microsoft.DocumentDB/databaseAccounts/sqlRoleAssignments@2024-11-15' = if (deployChildren && !empty(sourceVmPrincipalId)) {
  parent: cosmosAccount
  name: guid(cosmosAccount.id, sourceVmPrincipalId, 'DataContributor-SourceVM')
  properties: {
    roleDefinitionId: dataContributorRoleDefId
    principalId: sourceVmPrincipalId
    scope: cosmosAccount.id
  }
}

resource operatorRoleAssignment 'Microsoft.DocumentDB/databaseAccounts/sqlRoleAssignments@2024-11-15' = if (deployChildren && !empty(operatorPrincipalId) && operatorPrincipalId != sourceVmPrincipalId) {
  parent: cosmosAccount
  name: guid(cosmosAccount.id, operatorPrincipalId, 'DataContributor-Operator')
  properties: {
    roleDefinitionId: dataContributorRoleDefId
    principalId: operatorPrincipalId
    scope: cosmosAccount.id
  }
}

output accountId string = cosmosAccount.id
output accountName string = cosmosAccount.name
output endpoint string = cosmosAccount.properties.documentEndpoint
output databaseName string = databaseName
output verticesContainer string = nosqlContainerName
output edgesContainer string = nosqlContainerName
output gremlinContainer string = gremlinContainerName
output partitionKeyPath string = partitionKeyPath
