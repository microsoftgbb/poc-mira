targetScope = 'resourceGroup'

param apimName string
param tenantId string
param gatewayClientId string

@minLength(1)
param modelDeployment string

param apiName string = 'mira-realtime'
param apiPath string = 'mira-realtime/openai/v1/realtime'

@description('Existing Azure model account hostname, without scheme or path.')
param backendHostname string

@description('Enable only after the handshake authorization policy has been verified.')
param enableRealtime bool = false

var escapedTenant = replace(replace(replace(replace(tenantId, '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '"', '&quot;')
var escapedClient = replace(replace(replace(replace(gatewayClientId, '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '"', '&quot;')

resource apim 'Microsoft.ApiManagement/service@2024-05-01' existing = {
  name: apimName
}

resource realtime 'Microsoft.ApiManagement/service/apis@2024-05-01' = {
  parent: apim
  name: apiName
  properties: {
    displayName: 'MIRA Realtime'
    description: 'MIRA-only Entra-authenticated WebSocket passthrough. No audio caching or per-frame token policies.'
    apiRevision: '1'
    type: 'websocket'
    path: apiPath
    protocols: [
      'wss'
    ]
    serviceUrl: 'wss://${backendHostname}/openai/v1/realtime'
    subscriptionRequired: false
  }
}

resource handshake 'Microsoft.ApiManagement/service/apis/operations@2024-05-01' existing = {
  parent: realtime
  name: 'onHandshake'
}

resource handshakePolicy 'Microsoft.ApiManagement/service/apis/operations/policies@2024-05-01' = {
  parent: handshake
  name: 'policy'
  properties: {
    format: 'rawxml'
    value: format('''
<policies>
  <inbound>
    <choose>
      <when condition="{3}">
        <return-response>
          <set-status code="403" reason="Realtime disabled" />
        </return-response>
      </when>
    </choose>
    <validate-azure-ad-token tenant-id="{0}" failed-validation-httpcode="401" failed-validation-error-message="Unauthorized">
      <client-application-ids>
        <application-id>{1}</application-id>
      </client-application-ids>
      <audiences>
        <audience>https://ai.azure.com</audience>
        <audience>https://ai.azure.com/</audience>
      </audiences>
    </validate-azure-ad-token>
    <choose>
      <when condition='@(context.Request.Url.Query.GetValueOrDefault("model", "") != System.Text.Encoding.UTF8.GetString(Convert.FromBase64String("{2}")))'>
        <return-response>
          <set-status code="403" reason="Model not allowed" />
        </return-response>
      </when>
    </choose>
  </inbound>
  <backend>
    <base />
  </backend>
  <outbound>
    <base />
  </outbound>
  <on-error>
    <base />
  </on-error>
</policies>
''', escapedTenant, escapedClient, base64(modelDeployment), enableRealtime ? '@(false)' : '@(true)')
  }
}

output apiId string = realtime.id
output gatewayEndpoint string = '${apim.properties.gatewayUrl}/${apiPath}'
