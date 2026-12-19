targetScope = 'resourceGroup'

@allowed([
  'pod-a'
  'pod-b'
  'pod-c'
])
@description('Execution Pod identifier (pod-a: japaneast, pod-b: eastus2, pod-c: westus2).')
param podName string

@description('Azure region for all resources in this Pod.')
param location string = resourceGroup().location

@allowed([
  'wave1'
  'wave2'
  'wave3'
  'wave4'
  'drill'
  'drill-a'
  'drill-c'
  'drill-live'
  'drill-geo'
])
@description('Production simulation wave identifier.')
param wave string = 'wave1'

@description('Administrator username for all Pod Linux VMs.')
param adminUsername string = 'azureuser'

@description('SSH public key for the administrator user.')
param sshPublicKey string

@description('Allowed administrator CIDR block for inbound SSH (port 22).')
param allowedAdminCidr string

@description('Optional operator Entra ID principal ID for Cosmos DB Data Contributor RBAC.')
param operatorPrincipalId string = ''

@description('Whether to deploy the optional Azure Cosmos DB account for this Pod.')
param deployCosmos bool = false

@allowed([
  'Serverless'
  'Provisioned'
])
@description('Cosmos DB capacity mode when deployCosmos is true.')
param cosmosCapacityMode string = 'Serverless'

@minValue(1000)
@maxValue(1000000)
@description('Maximum autoscale RU/s per Cosmos DB container when cosmosCapacityMode is Provisioned.')
param cosmosMaxAutoscaleThroughput int = 10000

@description('VM SKU for source-vm (stays within the 100 vCPU regional quota).')
param sourceVmSku string = 'Standard_D8ds_v5'

@description('VM SKU for target-pg18-vm (PostgreSQL 18 + pggql).')
param targetPg18VmSku string = 'Standard_D8ds_v5'

@description('VM SKU for target-pg19-vm (PostgreSQL 19 + pggql).')
param targetPg19VmSku string = 'Standard_D8ds_v5'

@minValue(32)
@maxValue(65536)
@description('Premium SSD v2 data disk size in GiB per VM.')
param dataDiskSizeGiB int = 256

@minValue(3000)
@maxValue(80000)
@description('Premium SSD v2 provisioned IOPS per VM data disk.')
param dataDiskIops int = 3000

@minValue(125)
@maxValue(1200)
@description('Premium SSD v2 provisioned throughput in MB/s per VM data disk.')
param dataDiskMbps int = 250

@description('Availability Zone for VMs and Premium SSD v2 data disks.')
param availabilityZone string = '1'

param runId string

var resourceTags = {
  runId: runId
  project: 'pggql-tools'
  purpose: 'production-simulation'
  pod: podName
  wave: wave
  autoDelete: 'true'
}

var useBastion = wave == 'drill-a' || wave == 'drill-c' || wave == 'drill-live' || wave == 'drill-geo'
var bastionSubnet = '10.42.2.0/26'
var vnetName = 'vnet-${podName}-${wave}'
var subnetName = 'snet-${podName}'
var nsgName = 'nsg-${podName}-${wave}'
var cosmosAccountName = toLower('pgt${replace(podName, '-', '')}${uniqueString(resourceGroup().id, podName)}')

resource nsg 'Microsoft.Network/networkSecurityGroups@2024-01-01' = {
  name: nsgName
  location: location
  tags: resourceTags
  properties: {
    securityRules: [
      {
        name: useBastion ? 'Allow-Bastion-SSH' : 'Allow-Admin-SSH'
        properties: {
          description: 'Allow SSH from the designated management network.'
          protocol: 'Tcp'
          sourcePortRange: '*'
          destinationPortRange: '22'
          sourceAddressPrefix: useBastion ? bastionSubnet : allowedAdminCidr
          destinationAddressPrefix: '*'
          access: 'Allow'
          priority: 100
          direction: 'Inbound'
        }
      }
      {
        name: 'Allow-Internal-VNet-Graph-Ports'
        properties: {
          description: 'Allow internal VNet traffic on PostgreSQL (5432) and Neo4j (7687, 7474).'
          protocol: 'Tcp'
          sourcePortRange: '*'
          destinationPortRanges: [
            '5432'
            '7687'
            '7474'
          ]
          sourceAddressPrefix: 'VirtualNetwork'
          destinationAddressPrefix: 'VirtualNetwork'
          access: 'Allow'
          priority: 110
          direction: 'Inbound'
        }
      }
      {
        name: 'Deny-Internet-Graph-Ports'
        properties: {
          description: 'Explicitly deny external Internet access to database ports.'
          protocol: 'Tcp'
          sourcePortRange: '*'
          destinationPortRanges: [
            '5432'
            '7687'
            '7474'
          ]
          sourceAddressPrefix: 'Internet'
          destinationAddressPrefix: '*'
          access: 'Deny'
          priority: 200
          direction: 'Inbound'
        }
      }
    ]
  }
}

resource vnet 'Microsoft.Network/virtualNetworks@2024-01-01' = {
  name: vnetName
  location: location
  tags: resourceTags
  properties: {
    addressSpace: {
      addressPrefixes: [
        '10.42.0.0/16'
      ]
    }
    subnets: concat([
      {
        name: subnetName
        properties: {
          addressPrefix: '10.42.1.0/24'
          networkSecurityGroup: {
            id: nsg.id
          }
        }
      }
    ], useBastion ? [
      {
        name: 'AzureBastionSubnet'
        properties: {
          addressPrefix: bastionSubnet
        }
      }
    ] : [])
  }
}

resource bastionIp 'Microsoft.Network/publicIPAddresses@2024-01-01' = if (useBastion) {
  name: 'pip-bastion'
  location: location
  tags: resourceTags
  sku: { name: 'Standard' }
  properties: { publicIPAllocationMethod: 'Static' }
}

resource bastion 'Microsoft.Network/bastionHosts@2024-01-01' = if (useBastion) {
  name: 'bastion-${wave}'
  location: location
  tags: resourceTags
  sku: { name: 'Standard' }
  properties: {
    enableTunneling: true
    scaleUnits: 2
    ipConfigurations: [
      {
        name: 'bastion-ip'
        properties: {
          privateIPAllocationMethod: 'Dynamic'
          subnet: { id: '${vnet.id}/subnets/AzureBastionSubnet' }
          publicIPAddress: { id: bastionIp!.id }
        }
      }
    ]
  }
}

module sourceVm 'pod-vm.bicep' = {
  name: '${podName}-source-vm-deploy'
  params: {
    vmName: 'source-vm'
    location: location
    vmSku: sourceVmSku
    subnetId: vnet.properties.subnets[0].id
    adminUsername: adminUsername
    sshPublicKey: sshPublicKey
    dataDiskSizeGiB: dataDiskSizeGiB
    dataDiskIops: dataDiskIops
    dataDiskMbps: dataDiskMbps
    availabilityZone: availabilityZone
    tags: resourceTags
  }
}

module targetPg18Vm 'pod-vm.bicep' = {
  name: '${podName}-target-pg18-vm-deploy'
  params: {
    vmName: 'target-pg18-vm'
    location: location
    vmSku: targetPg18VmSku
    subnetId: vnet.properties.subnets[0].id
    adminUsername: adminUsername
    sshPublicKey: sshPublicKey
    dataDiskSizeGiB: dataDiskSizeGiB
    dataDiskIops: dataDiskIops
    dataDiskMbps: dataDiskMbps
    availabilityZone: availabilityZone
    tags: resourceTags
  }
}

module targetPg19Vm 'pod-vm.bicep' = {
  name: '${podName}-target-pg19-vm-deploy'
  params: {
    vmName: 'target-pg19-vm'
    location: location
    vmSku: targetPg19VmSku
    subnetId: vnet.properties.subnets[0].id
    adminUsername: adminUsername
    sshPublicKey: sshPublicKey
    dataDiskSizeGiB: dataDiskSizeGiB
    dataDiskIops: dataDiskIops
    dataDiskMbps: dataDiskMbps
    availabilityZone: availabilityZone
    tags: resourceTags
  }
}

module cosmosSource 'cosmos-source.bicep' = if (deployCosmos) {
  name: '${podName}-cosmos-source-deploy'
  params: {
    accountName: cosmosAccountName
    location: location
    geoDrill: wave == 'drill-geo'
    capacityMode: cosmosCapacityMode
    maxAutoscaleThroughput: cosmosMaxAutoscaleThroughput
    databaseName: 'sim_cosmos_db'
    publicNetworkAccess: 'Disabled'
    deployChildren: true
    sourceVmPrincipalId: sourceVm.outputs.principalId
    operatorPrincipalId: operatorPrincipalId
    tags: resourceTags
  }
}

module cosmosNsp 'cosmos-nsp.bicep' = if (deployCosmos) {
  name: '${podName}-cosmos-nsp-deploy'
  params: {
    nspName: 'nsp-${cosmosAccountName}'
    location: location
    tags: resourceTags
    cosmosAccountId: cosmosSource!.outputs.accountId
    allowedIps: useBastion ? [sourceVm.outputs.publicIp] : [
      sourceVm.outputs.publicIp
      allowedAdminCidr
    ]
  }
}

module cosmosSourcePerimeter 'cosmos-source.bicep' = if (deployCosmos) {
  name: '${podName}-cosmos-perimeter-deploy'
  params: {
    accountName: cosmosAccountName
    location: location
    geoDrill: wave == 'drill-geo'
    capacityMode: cosmosCapacityMode
    maxAutoscaleThroughput: cosmosMaxAutoscaleThroughput
    databaseName: 'sim_cosmos_db'
    publicNetworkAccess: 'SecuredByPerimeter'
    deployChildren: false
    tags: resourceTags
  }
  dependsOn: [
    cosmosNsp
  ]
}

output podName string = podName
output location string = location
output wave string = wave
output bastionId string = useBastion ? bastion!.id : ''
output vnetId string = vnet.id
output subnetId string = vnet.properties.subnets[0].id
output nsgId string = nsg.id

output sourceVm object = {
  vmId: sourceVm.outputs.vmId
  vmName: sourceVm.outputs.vmName
  privateIp: sourceVm.outputs.privateIp
  publicIp: sourceVm.outputs.publicIp
  dataDiskId: sourceVm.outputs.dataDiskId
}

output targetPg18Vm object = {
  vmId: targetPg18Vm.outputs.vmId
  vmName: targetPg18Vm.outputs.vmName
  privateIp: targetPg18Vm.outputs.privateIp
  publicIp: targetPg18Vm.outputs.publicIp
  dataDiskId: targetPg18Vm.outputs.dataDiskId
}

output targetPg19Vm object = {
  vmId: targetPg19Vm.outputs.vmId
  vmName: targetPg19Vm.outputs.vmName
  privateIp: targetPg19Vm.outputs.privateIp
  publicIp: targetPg19Vm.outputs.publicIp
  dataDiskId: targetPg19Vm.outputs.dataDiskId
}

output cosmosDeployed bool = deployCosmos
output cosmosAccountId string = deployCosmos ? cosmosSource!.outputs.accountId : ''
output cosmosAccountName string = deployCosmos ? cosmosSource!.outputs.accountName : ''
output cosmosEndpoint string = deployCosmos ? cosmosSource!.outputs.endpoint : ''
output cosmosDatabaseName string = deployCosmos ? cosmosSource!.outputs.databaseName : ''
output cosmosVerticesContainer string = deployCosmos ? cosmosSource!.outputs.verticesContainer : ''
output cosmosEdgesContainer string = deployCosmos ? cosmosSource!.outputs.edgesContainer : ''
output cosmosGremlinContainer string = deployCosmos ? cosmosSource!.outputs.gremlinContainer : ''
