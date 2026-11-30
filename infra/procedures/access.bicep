targetScope = 'resourceGroup'

@description('Existing Azure Managed Redis cache in this resource group. No cache settings are changed.')
param cacheName string

@description('Object/principal ID of the existing operator-router workload identity, not its client ID.')
param runtimeObjectId string

@description('Name for a dedicated content publisher identity. Do not reuse the runtime identity.')
param publisherIdentityName string

@description('Region for the new publisher identity, explicitly confirmed before deployment.')
param location string

@description('GitHub owner/repository permitted to publish reviewed content.')
param githubRepository string

@description('Protected GitHub environment with required reviewers and deployment branch restrictions.')
param githubEnvironment string = 'procedure-content-production'

@description('Enable only after the repository environment protection is configured.')
param enableGitHubPublisher bool = false

@description('Optional existing AKS OIDC issuer for an operator-controlled publisher Job.')
param publisherAksIssuer string = ''

@description('Exact publisher service-account subject; never the runtime service account.')
param publisherAksSubject string = ''

@minLength(1)
@description('Exact scoped read-only ACL emitted by prepare_access.py. No full-access default.')
param runtimeAccessString string

@minLength(1)
@description('Exact scoped publisher ACL emitted by prepare_access.py. No full-access default.')
param publisherAccessString string

resource cache 'Microsoft.Cache/redisEnterprise@2025-07-01' existing = {
  name: cacheName
}

resource database 'Microsoft.Cache/redisEnterprise/databases@2025-07-01' existing = {
  parent: cache
  name: 'default'
}

resource publisher 'Microsoft.ManagedIdentity/userAssignedIdentities@2023-01-31' = {
  name: publisherIdentityName
  location: location
}

resource publisherFederation 'Microsoft.ManagedIdentity/userAssignedIdentities/federatedIdentityCredentials@2023-01-31' = if (enableGitHubPublisher) {
  parent: publisher
  name: 'github-procedure-content'
  properties: {
    issuer: 'https://token.actions.githubusercontent.com'
    subject: 'repo:${githubRepository}:environment:${githubEnvironment}'
    audiences: [
      'api://AzureADTokenExchange'
    ]
  }
}

resource publisherAksFederation 'Microsoft.ManagedIdentity/userAssignedIdentities/federatedIdentityCredentials@2023-01-31' = if (!empty(publisherAksIssuer) && !empty(publisherAksSubject)) {
  parent: publisher
  name: 'aks-procedure-publisher'
  properties: {
    issuer: publisherAksIssuer
    subject: publisherAksSubject
    audiences: [
      'api://AzureADTokenExchange'
    ]
  }
}

// Older API versions silently grant full access instead of honoring custom ACLs.
resource runtimeAccess 'Microsoft.Cache/redisEnterprise/databases/accessPolicyAssignments@2026-05-01-preview' = {
  parent: database
  name: replace(guid(database.id, runtimeObjectId, 'procedure-reader'), '-', '')
  properties: {
    accessPolicyName: 'default'
    accessString: runtimeAccessString
    user: {
      objectId: runtimeObjectId
    }
  }
}

resource publisherAccess 'Microsoft.Cache/redisEnterprise/databases/accessPolicyAssignments@2026-05-01-preview' = {
  parent: database
  name: replace(guid(database.id, publisher.id, 'procedure-publisher'), '-', '')
  properties: {
    accessPolicyName: 'default'
    accessString: publisherAccessString
    user: {
      objectId: publisher.properties.principalId
    }
  }
}

output publisherClientId string = publisher.properties.clientId
output publisherObjectId string = publisher.properties.principalId
output publisherTenantId string = publisher.properties.tenantId
output runtimeAssignmentId string = runtimeAccess.id
output publisherAssignmentId string = publisherAccess.id
