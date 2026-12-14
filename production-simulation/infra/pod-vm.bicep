@description('Name of the Virtual Machine.')
param vmName string

@description('Azure region for the VM, NIC, Public IP, and Premium SSD v2 data disk.')
param location string

@description('Azure VM SKU size (must support Accelerated Networking and Premium SSD v2).')
param vmSku string

@description('Resource ID of the subnet to attach the VM NIC.')
param subnetId string

@description('Administrator username for the Linux VM.')
param adminUsername string

@description('SSH public key for the administrator account.')
param sshPublicKey string

@minValue(32)
@maxValue(65536)
@description('Size in GiB for the attached Premium SSD v2 data disk.')
param dataDiskSizeGiB int

@minValue(3000)
@maxValue(80000)
@description('Provisioned IOPS for the Premium SSD v2 data disk.')
param dataDiskIops int

@minValue(125)
@maxValue(1200)
@description('Provisioned throughput in MB/s for the Premium SSD v2 data disk.')
param dataDiskMbps int

@description('Availability Zone placement required by Premium SSD v2.')
param availabilityZone string = '1'

@description('Resource tags applied to all VM resources.')
param tags object

resource publicIp 'Microsoft.Network/publicIPAddresses@2024-01-01' = {
  name: '${vmName}-pip'
  location: location
  tags: tags
  zones: [
    availabilityZone
  ]
  sku: {
    name: 'Standard'
    tier: 'Regional'
  }
  properties: {
    publicIPAllocationMethod: 'Static'
    publicIPAddressVersion: 'IPv4'
    deleteOption: 'Delete'
  }
}

resource nic 'Microsoft.Network/networkInterfaces@2024-01-01' = {
  name: '${vmName}-nic'
  location: location
  tags: tags
  properties: {
    enableAcceleratedNetworking: true
    ipConfigurations: [
      {
        name: 'ipconfig1'
        properties: {
          privateIPAllocationMethod: 'Dynamic'
          subnet: {
            id: subnetId
          }
          publicIPAddress: {
            id: publicIp.id
            properties: {
              deleteOption: 'Delete'
            }
          }
        }
      }
    ]
  }
}

resource dataDisk 'Microsoft.Compute/disks@2024-03-02' = {
  name: '${vmName}-data-pv2'
  location: location
  tags: tags
  zones: [
    availabilityZone
  ]
  sku: {
    name: 'PremiumV2_LRS'
  }
  properties: {
    creationData: {
      createOption: 'Empty'
    }
    diskSizeGB: dataDiskSizeGiB
    diskIOPSReadWrite: dataDiskIops
    diskMBpsReadWrite: dataDiskMbps
  }
}

resource vm 'Microsoft.Compute/virtualMachines@2024-03-01' = {
  name: vmName
  location: location
  tags: tags
  zones: [
    availabilityZone
  ]
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    hardwareProfile: {
      vmSize: vmSku
    }
    osProfile: {
      computerName: vmName
      adminUsername: adminUsername
      linuxConfiguration: {
        disablePasswordAuthentication: true
        ssh: {
          publicKeys: [
            {
              path: '/home/${adminUsername}/.ssh/authorized_keys'
              keyData: sshPublicKey
            }
          ]
        }
      }
    }
    storageProfile: {
      imageReference: {
        publisher: 'Canonical'
        offer: 'ubuntu-24_04-lts'
        sku: 'server'
        version: 'latest'
      }
      osDisk: {
        name: '${vmName}-osdisk'
        createOption: 'FromImage'
        caching: 'ReadWrite'
        deleteOption: 'Delete'
        diskSizeGB: 64
        managedDisk: {
          storageAccountType: 'Premium_LRS'
        }
      }
      dataDisks: [
        {
          lun: 0
          name: dataDisk.name
          createOption: 'Attach'
          caching: 'None'
          deleteOption: 'Delete'
          managedDisk: {
            id: dataDisk.id
            storageAccountType: 'PremiumV2_LRS'
          }
        }
      ]
    }
    networkProfile: {
      networkInterfaces: [
        {
          id: nic.id
          properties: {
            deleteOption: 'Delete'
          }
        }
      ]
    }
  }
}

output vmId string = vm.id
output vmName string = vm.name
output privateIp string = nic.properties.ipConfigurations[0].properties.privateIPAddress
output publicIp string = publicIp.properties.ipAddress
output dataDiskId string = dataDisk.id
output principalId string = vm.identity.principalId
