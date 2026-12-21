from contratos.codice import leer_entrada, sin_prefijos

# Entrada inventada con la misma forma que las reales: prefijos sin declarar
# (se declaran en el <feed>), dos lotes y un lote adjudicado a una UTE.
ENTRADA = """<entry>
<id>https://contrataciondelestado.es/sindicacion/licitacionesPerfilContratante/1</id>
<link href="https://contrataciondelestado.es/wps/poc?uri=deeplink:detalle_licitacion&amp;idEvl=x"/>
<updated>2026-11-30T20:07:41.554+01:00</updated>
<cac-place-ext:ContractFolderStatus>
 <cbc:ContractFolderID>EXP-1/2026</cbc:ContractFolderID>
 <cbc-place-ext:ContractFolderStatusCode listURI="x">RES</cbc-place-ext:ContractFolderStatusCode>
 <cac-place-ext:LocatedContractingParty>
  <cbc:ContractingPartyTypeCode>3</cbc:ContractingPartyTypeCode>
  <cac:Party>
   <cac:PartyIdentification><cbc:ID schemeName="DIR3">L01000001</cbc:ID></cac:PartyIdentification>
   <cac:PartyIdentification><cbc:ID schemeName="NIF">P4611200I</cbc:ID></cac:PartyIdentification>
   <cac:PartyIdentification><cbc:ID schemeName="ID_PLATAFORMA">123</cbc:ID></cac:PartyIdentification>
   <cac:PartyName><cbc:Name>Ayuntamiento de Ejemplo</cbc:Name></cac:PartyName>
   <cac:PostalAddress><cbc:CityName>Ejemplo</cbc:CityName><cbc:PostalZone>46000</cbc:PostalZone></cac:PostalAddress>
  </cac:Party>
  <cac-place-ext:ParentLocatedParty><cac:PartyName><cbc:Name>Ayuntamientos</cbc:Name></cac:PartyName>
   <cac-place-ext:ParentLocatedParty><cac:PartyName><cbc:Name>ENTIDADES LOCALES</cbc:Name></cac:PartyName>
    <cac-place-ext:ParentLocatedParty><cac:PartyName><cbc:Name>Sector Público</cbc:Name></cac:PartyName>
    </cac-place-ext:ParentLocatedParty>
   </cac-place-ext:ParentLocatedParty>
  </cac-place-ext:ParentLocatedParty>
 </cac-place-ext:LocatedContractingParty>
 <cac:ProcurementProject>
  <cbc:Name>Obras de urbanización</cbc:Name>
  <cbc:TypeCode>3</cbc:TypeCode>
  <cac:BudgetAmount>
   <cbc:EstimatedOverallContractAmount currencyID="EUR">200000</cbc:EstimatedOverallContractAmount>
   <cbc:TotalAmount currencyID="EUR">242000</cbc:TotalAmount>
   <cbc:TaxExclusiveAmount currencyID="EUR">200000</cbc:TaxExclusiveAmount>
  </cac:BudgetAmount>
  <cac:RequiredCommodityClassification><cbc:ItemClassificationCode>45000000</cbc:ItemClassificationCode></cac:RequiredCommodityClassification>
  <cac:RealizedLocation><cbc:CountrySubentityCode>ES523</cbc:CountrySubentityCode></cac:RealizedLocation>
  <cac:PlannedPeriod><cbc:DurationMeasure unitCode="MON">6</cbc:DurationMeasure></cac:PlannedPeriod>
 </cac:ProcurementProject>
 <cac:ProcurementProjectLot>
  <cbc:ID schemeName="ID_LOTE">1</cbc:ID>
  <cac:ProcurementProject><cbc:Name>Calle A</cbc:Name>
   <cac:BudgetAmount><cbc:TaxExclusiveAmount currencyID="EUR">120000</cbc:TaxExclusiveAmount></cac:BudgetAmount>
  </cac:ProcurementProject>
 </cac:ProcurementProjectLot>
 <cac:ProcurementProjectLot>
  <cbc:ID schemeName="ID_LOTE">2</cbc:ID>
  <cac:ProcurementProject><cbc:Name>Calle B</cbc:Name>
   <cac:BudgetAmount><cbc:TaxExclusiveAmount currencyID="EUR">80000</cbc:TaxExclusiveAmount></cac:BudgetAmount>
  </cac:ProcurementProject>
 </cac:ProcurementProjectLot>
 <cac:TenderResult>
  <cbc:ResultCode>9</cbc:ResultCode>
  <cbc:AwardDate>2026-10-21</cbc:AwardDate>
  <cbc:ReceivedTenderQuantity>4</cbc:ReceivedTenderQuantity>
  <cbc:SMEAwardedIndicator>true</cbc:SMEAwardedIndicator>
  <cac:Contract><cbc:ID>C-1</cbc:ID><cbc:IssueDate>2026-11-02</cbc:IssueDate></cac:Contract>
  <cac:WinningParty>
   <cac:PartyIdentification><cbc:ID schemeName="NIF">B96584131</cbc:ID></cac:PartyIdentification>
   <cac:PartyName><cbc:Name>CONSULTORA EJEMPLO, S.L.</cbc:Name></cac:PartyName>
  </cac:WinningParty>
  <cac:AwardedTenderedProject>
   <cbc:ProcurementProjectLotID>1</cbc:ProcurementProjectLotID>
   <cac:LegalMonetaryTotal>
    <cbc:TaxExclusiveAmount currencyID="EUR">99000.50</cbc:TaxExclusiveAmount>
    <cbc:PayableAmount currencyID="EUR">119790.61</cbc:PayableAmount>
   </cac:LegalMonetaryTotal>
  </cac:AwardedTenderedProject>
 </cac:TenderResult>
 <cac:TenderResult>
  <cbc:ResultCode>3</cbc:ResultCode>
  <cac:AwardedTenderedProject><cbc:ProcurementProjectLotID>2</cbc:ProcurementProjectLotID></cac:AwardedTenderedProject>
 </cac:TenderResult>
 <cac:TenderingProcess>
  <cbc:ProcedureCode>1</cbc:ProcedureCode>
  <cbc:OverThresholdIndicator>false</cbc:OverThresholdIndicator>
 </cac:TenderingProcess>
 <cac-place-ext:ValidNoticeInfo>
  <cbc-place-ext:NoticeTypeCode>DOC_CN</cbc-place-ext:NoticeTypeCode>
  <cac-place-ext:AdditionalPublicationStatus><cac-place-ext:AdditionalPublicationDocumentReference>
   <cbc:IssueDate>2026-09-01</cbc:IssueDate>
  </cac-place-ext:AdditionalPublicationDocumentReference></cac-place-ext:AdditionalPublicationStatus>
 </cac-place-ext:ValidNoticeInfo>
 <cac-place-ext:ValidNoticeInfo>
  <cbc-place-ext:NoticeTypeCode>DOC_CAN_ADJ</cbc-place-ext:NoticeTypeCode>
  <cac-place-ext:AdditionalPublicationStatus><cac-place-ext:AdditionalPublicationDocumentReference>
   <cbc:IssueDate>2026-10-22</cbc:IssueDate>
  </cac-place-ext:AdditionalPublicationDocumentReference></cac-place-ext:AdditionalPublicationStatus>
 </cac-place-ext:ValidNoticeInfo>
</cac-place-ext:ContractFolderStatus>
</entry>"""


def test_sin_prefijos_quita_espacios_de_nombres():
    assert sin_prefijos('<cbc:ID schemeName="NIF">1</cbc:ID>') == '<ID schemeName="NIF">1</ID>'
    assert sin_prefijos('<at:deleted-entry at:ref="x"/>') == '<deleted-entry ref="x"/>'


def test_cabecera_del_expediente():
    e = leer_entrada(ENTRADA)
    assert e["expediente"] == "EXP-1/2026"
    assert e["estado"] == "RES"
    assert e["actualizado"] == "2026-11-30T20:07:41.554+01:00"
    assert e["tipo_contrato"] == "3"
    assert e["importe_sin_iva"] == 200000.0
    assert e["cpvs"] == ["45000000"]
    assert e["duracion"] == 6.0 and e["duracion_unidad"] == "MON"
    assert e["sara"] is False
    assert e["fecha_publicacion"] == "2026-09-01"
    assert e["fecha_anuncio"] == "2026-09-01"


def test_organo_y_jerarquia_de_lo_general_a_lo_concreto():
    e = leer_entrada(ENTRADA)
    assert (e["org_id"], e["org_nif"], e["org_dir3"]) == ("123", "P4611200I", "L01000001")
    assert e["org_jerarquia"] == ["Sector Público", "ENTIDADES LOCALES", "Ayuntamientos"]


def test_lotes_y_resultados():
    e = leer_entrada(ENTRADA)
    assert [l["lote"] for l in e["lotes"]] == ["1", "2"]
    assert e["lotes"][1]["importe_sin_iva"] == 80000.0
    adjudicado, desierto = e["resultados"]
    assert adjudicado["lote"] == "1"
    assert adjudicado["ofertas"] == 4
    assert adjudicado["importe_sin_iva"] == 99000.5
    assert adjudicado["fecha_formalizacion"] == "2026-11-02"
    assert adjudicado["adjudicatarios"] == [
        {"id": "B96584131", "esquema": "NIF", "nombre": "CONSULTORA EJEMPLO, S.L.", "nuts": None}]
    assert desierto["resultado"] == "3" and desierto["adjudicatarios"] == []


def test_entrada_sin_expediente_no_rompe():
    e = leer_entrada("<entry><id>x</id><updated>2026-01-01T00:00:00+01:00</updated></entry>")
    assert e["id_entrada"] == "x" and e["expediente"] is None and e["resultados"] == []
