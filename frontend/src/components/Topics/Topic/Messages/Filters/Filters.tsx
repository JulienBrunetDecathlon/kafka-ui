import 'react-datepicker/dist/react-datepicker.css';

import {
  SerdeUsage,
  TopicMessageConsuming,
  TopicMessage,
} from 'generated-sources';
import React, { ChangeEvent, useMemo, useRef, useState } from 'react';
import MultiSelect from 'components/common/MultiSelect/MultiSelect.styled';
import Select from 'components/common/Select/Select';
import { Button } from 'components/common/Button/Button';
import Search from 'components/common/Search/Search';
import PlusIcon from 'components/common/Icons/PlusIcon';
import { getSerdeOptions } from 'components/Topics/Topic/SendMessage/utils';
import {
  getKeyPartition,
  KeyPartitionAlgorithm,
  useRegisterSmartFilter,
  useSerdes,
} from 'lib/hooks/api/topicMessages';
import useAppParams from 'lib/hooks/useAppParams';
import { RouteParamsClusterTopic } from 'lib/paths';
import { useMessagesFilters } from 'lib/hooks/useMessagesFilters';
import { ModeOptions } from 'lib/hooks/filterUtils';
import { useTopicDetails } from 'lib/hooks/api/topics';
import { useMessageFiltersStore } from 'lib/hooks/useMessageFiltersStore';
import { showAlert } from 'lib/errorHandling';
import EditIcon from 'components/common/Icons/EditIcon';
import CloseIcon from 'components/common/Icons/CloseIcon';
import FlexBox from 'components/common/FlexBox/FlexBox';
import useDataSaver from 'lib/hooks/useDataSaver';
import ExportIcon from 'components/common/Icons/ExportIcon';
import { Dropdown, DropdownItem } from 'components/common/Dropdown';

import * as S from './Filters.styled';
import {
  ADD_FILTER_ID,
  filterOptions,
  isLiveMode,
  isModeOffsetSelector,
  isModeOptionWithInput,
} from './utils';
import FiltersSideBar from './FiltersSideBar';
import FiltersMetrics from './FiltersMetrics';

interface MessageData {
  Value: string | undefined;
  Offset: number;
  Key: string | undefined;
  Partition: number;
  Headers: { [key: string]: string | undefined } | undefined;
  Timestamp: Date;
}

const CSV_COLUMNS = [
  'Value',
  'Offset',
  'Key',
  'Partition',
  'Headers',
  'Timestamp',
] as const;

const FORMULA_TRIGGER = /^[=+\-@\t\r]/;

const toCsvCell = (value: unknown) => {
  const text = String(value ?? '');
  const inert = FORMULA_TRIGGER.test(text) ? `'${text}` : text;
  return `"${inert.replace(/"/g, '""')}"`;
};

const convertToCSV = (messagesData: MessageData[]) =>
  [
    CSV_COLUMNS.join(','),
    ...messagesData.map((msg) =>
      CSV_COLUMNS.map((column) =>
        toCsvCell(
          column === 'Headers' ? JSON.stringify(msg[column] || {}) : msg[column]
        )
      ).join(',')
    ),
  ].join('\n');

const fileNameTimestamp = () =>
  new Date().toISOString().slice(0, 19).replace(/:/g, '-');

const KEY_SEARCH_FILTER_ID = 'Key search';

export interface FiltersProps {
  phaseMessage?: string;
  consumptionStats?: TopicMessageConsuming;
  isFetching: boolean;
  abortFetchData: () => void;
  messages?: TopicMessage[];
}

const Filters: React.FC<FiltersProps> = ({
  consumptionStats,
  isFetching,
  abortFetchData,
  phaseMessage,
  messages = [],
}) => {
  const { clusterName, topicName } = useAppParams<RouteParamsClusterTopic>();

  const {
    mode,
    setMode,
    date,
    setTimeStamp,
    keySerde,
    setKeySerde,
    valueSerde,
    setValueSerde,
    offset,
    setOffsetValue,
    search,
    setSearch,
    partitions: p,
    setPartition,
    setKeySearch,
    clearKeySearch,
    smartFilter,
    setSmartFilter,
    refreshData,
  } = useMessagesFilters(topicName);

  const { data: topic } = useTopicDetails({ clusterName, topicName });
  const [createdEditedSmartId, setCreatedEditedSmartId] = useState<string>();
  const [targetKeyPartition, setTargetKeyPartition] = useState(false);
  const [partitionAlgorithm, setPartitionAlgorithm] =
    useState<KeyPartitionAlgorithm>('KAFKA');
  const [isKeySearchPending, setIsKeySearchPending] = useState(false);
  const manualPartitions = useRef<string[]>([]);
  const saveFilter = useMessageFiltersStore((state) => state.save);
  const removeFilter = useMessageFiltersStore((state) => state.remove);
  const { mutateAsync: registerSmartFilter } = useRegisterSmartFilter({
    clusterName,
    topicName,
  });
  const { json: exportedJson, csv: exportedCsv } = useMemo(() => {
    const exported: MessageData[] = messages.map((message: TopicMessage) => ({
      Value: message.value,
      Offset: message.offset,
      Key: message.key,
      Partition: message.partition,
      Headers: message.headers,
      Timestamp: message.timestamp,
    }));

    return {
      json: JSON.stringify(exported, null, '\t'),
      csv: convertToCSV(exported),
    };
  }, [messages]);

  const baseFileName = `topic-messages_${fileNameTimestamp()}`;

  const jsonSaver = useDataSaver(`${baseFileName}.json`, exportedJson);
  const csvSaver = useDataSaver(`${baseFileName}.csv`, exportedCsv);

  const partitions = useMemo(() => {
    return (topic?.partitions || []).reduce<{
      dict: Record<string, { label: string; value: number }>;
      list: { label: string; value: number }[];
    }>(
      (acc, currentValue) => {
        const label = {
          label: `Partition #${currentValue.partition.toString()}`,
          value: currentValue.partition,
        };

        acc.dict[label.value] = label;
        acc.list.push(label);
        return acc;
      },
      { dict: {}, list: [] }
    );
  }, [topic?.partitions]);

  const partitionValue = useMemo(() => {
    return p.map((value) => partitions.dict[value]);
  }, [p, partitions]);

  const { data: serdes = {}, isLoading } = useSerdes({
    clusterName,
    topicName,
    use: SerdeUsage.DESERIALIZE,
  });

  const searchByKey = async (
    key: string,
    algorithm = partitionAlgorithm
  ) => {
    if (!key) {
      if (smartFilter?.id === KEY_SEARCH_FILTER_ID) {
        removeFilter(KEY_SEARCH_FILTER_ID);
        clearKeySearch(manualPartitions.current, true);
      } else {
        setSearch('');
      }
      return;
    }

    setIsKeySearchPending(true);
    try {
      const partition = await getKeyPartition({
        clusterName,
        topicName,
        key,
        algorithm,
      });
      const filterCode = `has(record.keyAsText) && record.keyAsText == ${JSON.stringify(
        key
      )}`;
      const { id } = await registerSmartFilter({ filterCode });
      if (!id) {
        throw new Error('The server did not return a registered filter ID.');
      }

      const filter = {
        id: KEY_SEARCH_FILTER_ID,
        value: filterCode,
        filterCode: id,
      };
      saveFilter(filter);
      setKeySearch(key, partition, filter);
    } catch (error) {
      showAlert('error', {
        title: 'Key search failed',
        message:
          error instanceof Error ? error.message : 'Unable to search this key.',
      });
    } finally {
      setIsKeySearchPending(false);
    }
  };

  const handleSearchChange = (value: string) => {
    if (targetKeyPartition) {
      void searchByKey(value);
      return;
    }
    setSearch(value);
  };

  const handleTargetKeyPartitionChange = (enabled: boolean) => {
    setTargetKeyPartition(enabled);
    if (enabled) {
      manualPartitions.current = p;
      if (search) {
        void searchByKey(search);
      }
      return;
    }

    if (smartFilter?.id === KEY_SEARCH_FILTER_ID) {
      removeFilter(KEY_SEARCH_FILTER_ID);
      clearKeySearch(manualPartitions.current);
    } else {
      setPartition(
        manualPartitions.current
          .map((partition) => partitions.dict[partition])
          .filter((partition) => partition !== undefined)
      );
    }
    manualPartitions.current = [];
  };

  const handlePartitionAlgorithmChange = (algorithm: KeyPartitionAlgorithm) => {
    setPartitionAlgorithm(algorithm);
    if (targetKeyPartition && search) {
      void searchByKey(search, algorithm);
    }
  };

  const handleRefresh = () => {
    if (isLiveMode(mode) && isFetching) {
      abortFetchData();
    }
    refreshData();
  };

  return (
    <FlexBox flexDirection="column" padding="0 16px">
      <FlexBox width="100%" justifyContent="space-between" margin="10px 0 0 0">
        <FlexBox gap="8px" alignItems="flex-end" flexWrap="wrap">
          <S.FilterModeTypeSelectorWrapper>
            <S.FilterModeTypeSelect
              id="selectSeekType"
              onChange={setMode}
              value={mode}
              selectSize="M"
              minWidth="100px"
              options={ModeOptions}
            />

            {isModeOptionWithInput(mode) &&
              (isModeOffsetSelector(mode) ? (
                <S.OffsetSelector
                  id="offset"
                  type="text"
                  inputSize="M"
                  value={offset}
                  placeholder="Offset"
                  onChange={({
                    target: { value },
                  }: ChangeEvent<HTMLInputElement>) => {
                    setOffsetValue(value);
                  }}
                />
              ) : (
                <S.DatePickerInput
                  selected={date}
                  onChange={setTimeStamp}
                  showTimeInput
                  timeInputLabel="Time:"
                  dateFormat="MMM d, yyyy"
                  placeholderText="Select timestamp"
                />
              ))}
          </S.FilterModeTypeSelectorWrapper>
          <MultiSelect
            disabled={isLoading || targetKeyPartition}
            options={partitions.list}
            filterOptions={filterOptions}
            onChange={setPartition}
            value={partitionValue}
            labelledBy="partitionsOptions"
            overrideStrings={{
              selectSomeItems: 'Select partitions',
            }}
          />
          <Select
            id="selectKeySerdeOptions"
            aria-labelledby="selectKeySerdeOptions"
            onChange={setKeySerde}
            minWidth="170px"
            options={getSerdeOptions(serdes.key || [])}
            value={keySerde}
            selectSize="M"
            placeholder="Key Serde"
          />
          <Select
            id="selectValueSerdeOptions"
            aria-labelledby="selectValueSerdeOptions"
            onChange={setValueSerde}
            options={getSerdeOptions(serdes.value || [])}
            value={valueSerde}
            minWidth="170px"
            selectSize="M"
            placeholder="Value Serde"
          />
          <Button
            type="submit"
            buttonType="secondary"
            buttonSize="M"
            onClick={handleRefresh}
            style={{ fontWeight: 500 }}
          >
            Refresh
          </Button>
        </FlexBox>

        <FlexBox gap="8px" alignItems="center">
          <Search
            placeholder={targetKeyPartition ? 'Exact key' : 'Search'}
            value={search}
            onChange={handleSearchChange}
            disabled={isKeySearchPending}
          />
          <label style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
            <input
              type="checkbox"
              checked={targetKeyPartition}
              onChange={(event) =>
                handleTargetKeyPartitionChange(event.target.checked)
              }
            />
            Target key partition
          </label>
          {targetKeyPartition && (
            <fieldset
              aria-label="Key partition algorithm"
              style={{ display: 'flex', gap: 8, border: 0, padding: 0 }}
            >
              <label>
                <input
                  type="radio"
                  name="keyPartitionAlgorithm"
                  value="KAFKA"
                  checked={partitionAlgorithm === 'KAFKA'}
                  onChange={() => handlePartitionAlgorithmChange('KAFKA')}
                />
                Kafka Java (Murmur2)
              </label>
              <label>
                <input
                  type="radio"
                  name="keyPartitionAlgorithm"
                  value="CRC32"
                  checked={partitionAlgorithm === 'CRC32'}
                  onChange={() => handlePartitionAlgorithmChange('CRC32')}
                />
                Python (CRC32)
              </label>
            </fieldset>
          )}
          <Dropdown
            disabled={isFetching || messages.length === 0}
            aria-label="Export messages"
            openBtnEl={
              <Button buttonType="secondary" buttonSize="M">
                <ExportIcon />
                Export
              </Button>
            }
          >
            <DropdownItem onClick={jsonSaver.saveFile}>
              Export JSON
            </DropdownItem>
            <DropdownItem onClick={csvSaver.saveFile}>Export CSV</DropdownItem>
          </Dropdown>
        </FlexBox>
      </FlexBox>
      <FlexBox
        gap="10px"
        alignItems="center"
        justifyContent="flex-start"
        padding="8px 0 5px"
      >
        <Button
          buttonType="secondary"
          buttonSize="M"
          onClick={() => setCreatedEditedSmartId(ADD_FILTER_ID)}
        >
          <PlusIcon />
          Add Filters
        </Button>
        {smartFilter && (
          <S.ActiveSmartFilter data-testid="activeSmartFilter">
            <S.SmartFilterName>{smartFilter.id}</S.SmartFilterName>
            <S.EditSmartFilterIcon
              onClick={() => setCreatedEditedSmartId(smartFilter.id)}
              disabled={!!createdEditedSmartId}
            >
              <EditIcon />
            </S.EditSmartFilterIcon>
            <S.DeleteSmartFilterIcon
              onClick={() => {
                setSmartFilter(null);
              }}
              disabled={!!createdEditedSmartId}
            >
              <CloseIcon />
            </S.DeleteSmartFilterIcon>
          </S.ActiveSmartFilter>
        )}
      </FlexBox>
      <FiltersSideBar
        setClose={() => setCreatedEditedSmartId('')}
        smartFilter={smartFilter}
        setSmartFilter={setSmartFilter}
        setFilterName={setCreatedEditedSmartId}
        filterName={createdEditedSmartId}
      />
      {consumptionStats && (
        <FiltersMetrics
          mode={mode}
          isFetching={isFetching}
          phaseMessage={phaseMessage}
          abortFetchData={abortFetchData}
          consumptionStats={consumptionStats}
        />
      )}
    </FlexBox>
  );
};

export default Filters;
