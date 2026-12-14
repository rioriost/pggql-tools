@description('Name of the Network Security Perimeter')
param nspName string

@description('Azure region')
param location string = resourceGroup().location

@description('Resource tags')
param tags object = {}

@description('Resource ID of the Cosmos DB account to associate')
param cosmosAccountId string

@description('Allowed public IPv4 addresses or CIDRs for inbound access')
param allowedIps array = []

var normalizedPrefixes = [for ip in allowedIps: contains(ip, '/') ? ip : '${ip}/32']

resource nsp 'Microsoft.Network/networkSecurityPerimeters@2025-07-01' = {
  name: nspName
  location: location
  tags: tags
}

resource profile 'Microsoft.Network/networkSecurityPerimeters/profiles@2025-07-01' = {
  parent: nsp
  name: 'defaultProfile'
  location: location
}

resource inboundRule 'Microsoft.Network/networkSecurityPerimeters/profiles/accessRules@2025-07-01' = if (!empty(allowedIps)) {
  parent: profile
  name: 'Allow-Pod-And-Operator-IPs'
  location: location
  properties: {
    direction: 'Inbound'
    addressPrefixes: normalizedPrefixes
  }
}

resource cosmosAssoc 'Microsoft.Network/networkSecurityPerimeters/resourceAssociations@2025-07-01' = {
  parent: nsp
  name: 'cosmos-assoc'
  location: location
  properties: {
    privateLinkResource: {
      id: cosmosAccountId
    }
    profile: {
      id: profile.id
    }
    accessMode: 'Enforced'
  }
  dependsOn: [
    inboundRule
  ]
}

output nspId string = nsp.id
