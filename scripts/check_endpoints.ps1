param(
    [string]$BaseUrl = "http://127.0.0.1:8020",
    [string]$UserName = "test@example.com",
    [string]$GroupId = "group-1",
    [int]$UploadType = 2,
    [string]$FileName = "Abatacept (Orencia) for Injection for Intravenous Use.pdf",
    [string]$FileUrl = "https://example.blob.core.windows.net/test/Abatacept%20(Orencia)%20for%20Injection%20for%20Intravenous%20Use.pdf",
    [int]$FileSize = 324842,
    [string]$Timestamp = "2026-01-13T04:44:02Z"
)

$results = @()

function Get-ErrorBody {
    param([Parameter(Mandatory = $true)]$Exception)

    if ($null -eq $Exception.Response) {
        return $Exception.Message
    }

    try {
        $reader = New-Object System.IO.StreamReader($Exception.Response.GetResponseStream())
        try {
            return $reader.ReadToEnd()
        }
        finally {
            $reader.Close()
        }
    }
    catch {
        return $Exception.Message
    }
}

function Invoke-Endpoint {
    param(
        [Parameter(Mandatory = $true)][string]$Name,
        [Parameter(Mandatory = $true)][string]$Method,
        [Parameter(Mandatory = $true)][string]$Uri,
        [int[]]$ExpectedStatus = @(200),
        [string]$Body
    )

    $status = -1
    $content = ""

    try {
        $request = @{
            Method = $Method
            Uri = $Uri
            Headers = @{ Accept = "application/json" }
            UseBasicParsing = $true
        }

        if ($PSBoundParameters.ContainsKey("Body")) {
            $request["ContentType"] = "application/json"
            $request["Body"] = $Body
        }

        $response = Invoke-WebRequest @request
        $status = [int]$response.StatusCode
        $content = $response.Content
    }
    catch {
        $statusCode = $null
        if ($null -ne $_.Exception.Response -and $null -ne $_.Exception.Response.StatusCode) {
            $statusCode = [int]$_.Exception.Response.StatusCode
        }

        if ($null -ne $statusCode) {
            $status = $statusCode
        }
        $content = Get-ErrorBody -Exception $_.Exception
    }

    $passed = $ExpectedStatus -contains $status
    $results += [pscustomobject]@{
        Name = $Name
        Method = $Method
        Uri = $Uri
        Status = $status
        Passed = $passed
    }

    $label = if ($passed) { "PASS" } else { "FAIL" }
    Write-Host ""
    Write-Host ("[{0}] {1} {2} -> {3}" -f $label, $Method.ToUpperInvariant(), $Name, $status)
    Write-Host $content
}

$ingestBody = @{
    user_name = $UserName
    upload_type = $UploadType
    group_id = $GroupId
    cloud_provider = "azure"
    filedetails = @(
        @{
            file_name = $FileName
            blob_url = $FileUrl
            metadata = @{
                file_name = $FileName
                file_type = "pdf"
                created_date = $Timestamp
                updated_date = $Timestamp
                file_size = $FileSize
                author = "tester"
                source = $FileUrl
                group_id = $GroupId
            }
        }
    )
} | ConvertTo-Json -Depth 10

$searchBody = @{
    user_name = $UserName
    user_latest_query = "What are the medically necessary initial therapy criteria for abatacept IV?"
    group_id = $GroupId
    top = 3
} | ConvertTo-Json -Depth 10

$azureValidationBody = @(
    @{
        eventType = "Microsoft.EventGrid.SubscriptionValidationEvent"
        data = @{
            validationCode = "validation-code-123"
        }
    }
) | ConvertTo-Json -Depth 10

$azureCreatedBody = @(
    @{
        id = "evt-1"
        eventType = "Microsoft.Storage.BlobCreated"
        eventTime = $Timestamp
        data = @{
            url = $FileUrl
            contentLength = $FileSize
            contentType = "application/pdf"
        }
    }
) | ConvertTo-Json -Depth 10

$s3Body = @{
    Records = @(
        @{
            eventName = "ObjectCreated:Put"
            eventTime = $Timestamp
            s3 = @{
                bucket = @{ name = "sample-bucket" }
                object = @{
                    key = "incoming/$FileName"
                    size = $FileSize
                    eTag = "etag-1"
                }
            }
        }
    )
} | ConvertTo-Json -Depth 10

Invoke-Endpoint -Name "/health" -Method "GET" -Uri "$BaseUrl/health" -ExpectedStatus 200
Invoke-Endpoint -Name "/api/v1/documents" -Method "GET" -Uri "$BaseUrl/api/v1/documents?user_name=$UserName" -ExpectedStatus 200
Invoke-Endpoint -Name "/api/v1/documents/ingest" -Method "POST" -Uri "$BaseUrl/api/v1/documents/ingest" -ExpectedStatus 202 -Body $ingestBody
Invoke-Endpoint -Name "/api/v1/search" -Method "POST" -Uri "$BaseUrl/api/v1/search" -ExpectedStatus 200 -Body $searchBody
Invoke-Endpoint -Name "/api/v1/events/azure/blob (validation)" -Method "POST" -Uri "$BaseUrl/api/v1/events/azure/blob?user_name=$UserName&upload_type=$UploadType&group_id=$GroupId" -ExpectedStatus 200 -Body $azureValidationBody
Invoke-Endpoint -Name "/api/v1/events/azure/blob (created)" -Method "POST" -Uri "$BaseUrl/api/v1/events/azure/blob?user_name=$UserName&upload_type=$UploadType&group_id=$GroupId" -ExpectedStatus 202 -Body $azureCreatedBody
Invoke-Endpoint -Name "/api/v1/events/aws/s3" -Method "POST" -Uri "$BaseUrl/api/v1/events/aws/s3?user_name=$UserName&upload_type=$UploadType&group_id=$GroupId" -ExpectedStatus 202 -Body $s3Body

$failed = @($results | Where-Object { -not $_.Passed })
Write-Host ""
Write-Host "Summary"
Write-Host ("Passed: {0}" -f (@($results | Where-Object Passed).Count))
Write-Host ("Failed: {0}" -f $failed.Count)

if ($failed.Count -gt 0) {
    exit 1
}
